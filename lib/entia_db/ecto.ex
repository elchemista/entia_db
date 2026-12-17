if Code.ensure_loaded?(Ecto.Schema) do
  defmodule EntiaDB.Ecto do
    @moduledoc """
    Ecto schemas as EntiaDB objects.

    This is not an Ecto adapter: it does not run Ecto queries. It maps a
    schema struct to an EntiaDB object and back, so one schema can describe
    a PostgreSQL table and an EntiaDB type alike, and its changesets keep
    validating writes.

      * the type is the schema source (`schema "orders"` → `order` objects
        of type `"orders"`), the key the primary key;
      * each field becomes an EntiaDB field that rules, indexes and
        subscriptions can read. Timestamps are stored as integer
        microseconds since the Unix epoch, so they sort and compare
        numerically; maps, arrays and embedded schemas as JSON text; dates,
        decimals and other types in their JSON form. `nil` fields are
        omitted, so unique indexes ignore them as PostgreSQL ignores `NULL`.

    ```elixir
    {:ok, order} = EntiaDB.Ecto.insert(db, Order.changeset(%Order{id: "o1"}, params))
    {:ok, [{^order, version}]} = EntiaDB.Ecto.find(db, Order, :customer_id, "c1")
    {:ok, _rev} =
      EntiaDB.write(db, [
        EntiaDB.Ecto.expect(order, version),
        EntiaDB.Ecto.put_op(%{order | status: "paid"})
      ])
    ```

    Select opaque fields with `etf: [:trajectory, :payload]` on a write or
    define `def __entia_etf_fields__, do: [:trajectory, :payload]` in the
    schema. Keep fields used by indexes, rules and aggregates as scalars.
    ETF stores the original Elixir value, including map key types, and loads
    it with `:erlang.binary_to_term/2` and `[:safe]`. Atoms in a term must
    already exist on the reading node. Existing JSON fields still load.
    Maps, arrays and embedded schemas stored as JSON need OTP 27 or later (`:json`).
    """

    alias EntiaDB.Error

    @timestamps [:utc_datetime, :utc_datetime_usec, :naive_datetime, :naive_datetime_usec]

    @doc "EntiaDB type of a schema: its source."
    @spec type(module()) :: String.t()
    def type(schema), do: schema.__schema__(:source)

    @doc "Identity of a struct, or of `{schema, id}`."
    @spec identity(struct() | {module(), term()}) :: EntiaDB.identity()
    def identity({schema, id}), do: {:object, type(schema), id}
    def identity(%schema{} = struct), do: identity({schema, key(struct)})

    @doc "Primary key value of a struct. The schema needs a single primary key."
    @spec key(struct()) :: term()
    def key(%schema{} = struct) do
      case schema.__schema__(:primary_key) do
        [field] ->
          Map.fetch!(struct, field)

        fields ->
          raise ArgumentError, "#{inspect(schema)} needs one primary key, has #{inspect(fields)}"
      end
    end

    @doc "Fields for a write. Use `etf: [:field]` to encode selected values as opaque ETF."
    @spec dump(struct(), keyword()) :: %{String.t() => term()}
    def dump(%schema{} = struct, opts \\ []) do
      fields = schema.__schema__(:fields)

      raw =
        Keyword.get_lazy(opts, :etf, fn ->
          if function_exported?(schema, :__entia_etf_fields__, 0),
            do: schema.__entia_etf_fields__(),
            else: []
        end)

      unless is_list(raw) and
               Enum.all?(raw, &(&1 in fields and &1 not in schema.__schema__(:primary_key))) do
        raise ArgumentError, "etf must list non-primary-key schema fields"
      end

      for field <- fields,
          value <- [Map.fetch!(struct, field)],
          value != nil,
          into: %{} do
        stored =
          if field in raw,
            do: EntiaDB.etf(value),
            else: dump_value(schema.__schema__(:type, field), value)

        {source(schema, field), stored}
      end
    end

    @doc "Struct of `schema` from EntiaDB fields."
    @spec load(module(), map()) :: struct()
    def load(schema, fields) do
      values =
        for field <- schema.__schema__(:fields),
            stored <- [Map.get(fields, Atom.to_string(schema.__schema__(:field_source, field)))],
            stored != nil,
            into: %{} do
          {field, load_value(schema.__schema__(:type, field), stored)}
        end

      schema |> struct(values) |> Ecto.put_meta(state: :loaded)
    end

    # Primitives already in EntiaDB's representation need no Ecto conversion.
    defguardp native_scalar(type, value)
              when (type in [:id, :integer] and is_integer(value)) or
                     (type in [:binary_id, :string] and is_binary(value)) or
                     (type == :boolean and is_boolean(value)) or
                     (type == :float and is_float(value))

    @doc "Scalar of one field value, as `dump/1` stores it."
    @spec dump_value(Ecto.Type.t(), term()) :: term()
    def dump_value(_type, nil), do: nil
    def dump_value(type, value) when native_scalar(type, value), do: value

    def dump_value(type, value) do
      primitive = Ecto.Type.type(type)

      cond do
        primitive in @timestamps ->
          timestamp(value)

        # EntiaDB strings are UTF-8: raw bytes are stored as Base64.
        primitive == :binary ->
          {:ok, dumped} = Ecto.Type.dump(type, value)
          Base.encode64(dumped)

        true ->
          dump_json(type, value)
      end
    end

    defp dump_json(type, value) do
      {:ok, dumped} = Ecto.Type.embedded_dump(type, value, :json)

      case jsonable(dumped) do
        composite when is_map(composite) or is_list(composite) ->
          IO.iodata_to_binary(:json.encode(composite))

        scalar ->
          scalar
      end
    end

    @doc "Field value from its stored scalar."
    @spec load_value(Ecto.Type.t(), term()) :: term()
    # The ETF version byte cannot start a UTF-8 string or legacy JSON.
    def load_value(type, {:bytes, data}), do: load_value(type, data)
    def load_value(_, <<131, _::binary>> = data), do: :erlang.binary_to_term(data, [:safe])
    def load_value(type, value) when native_scalar(type, value), do: value

    def load_value(type, stored) do
      value = decode_scalar(Ecto.Type.type(type), stored)

      case Ecto.Type.embedded_load(type, value, :json) do
        {:ok, loaded} -> loaded
        :error -> raise ArgumentError, "cannot load #{inspect(stored)} as #{inspect(type)}"
      end
    end

    defp decode_scalar(type, stored) when type in @timestamps and is_integer(stored),
      do: DateTime.from_unix!(stored, :microsecond)

    defp decode_scalar(:binary, stored) when is_binary(stored), do: Base.decode64!(stored)

    defp decode_scalar(type, stored) do
      if composite?(type) and is_binary(stored), do: decode_json(stored), else: stored
    end

    # JSON terms: structs that Ecto keeps in its JSON form become text.
    defp jsonable(%Decimal{} = d), do: Decimal.to_string(d, :normal)
    defp jsonable(%Date{} = d), do: Date.to_iso8601(d)
    defp jsonable(%Time{} = t), do: Time.to_iso8601(t)
    defp jsonable(%DateTime{} = dt), do: DateTime.to_iso8601(dt)
    defp jsonable(%NaiveDateTime{} = dt), do: NaiveDateTime.to_iso8601(dt)
    defp jsonable(%_{} = struct), do: struct |> Map.from_struct() |> jsonable()

    defp jsonable(map) when is_map(map),
      do: Map.new(map, fn {k, v} -> {to_string(k), jsonable(v)} end)

    defp jsonable(list) when is_list(list), do: Enum.map(list, &jsonable/1)

    defp jsonable(atom) when is_atom(atom) and atom not in [nil, true, false],
      do: Atom.to_string(atom)

    defp jsonable(nil), do: :null
    defp jsonable(value), do: value

    # OTP's :json uses the atom `null`; Ecto expects `nil`.
    defp decode_json(text), do: text |> :json.decode() |> nulls()

    defp nulls(:null), do: nil
    defp nulls(map) when is_map(map), do: Map.new(map, fn {k, v} -> {k, nulls(v)} end)
    defp nulls(list) when is_list(list), do: Enum.map(list, &nulls/1)
    defp nulls(value), do: value

    defp composite?(primitive), do: primitive == :map or is_tuple(primitive)

    defp timestamp(%DateTime{} = dt), do: DateTime.to_unix(dt, :microsecond)

    defp timestamp(%NaiveDateTime{} = dt),
      do: dt |> DateTime.from_naive!("Etc/UTC") |> timestamp()

    # ---- Reads ------------------------------------------------------------

    @doc "Structs with these primary keys and their versions; `nil` for missing ones."
    @spec fetch(EntiaDB.db(), module(), [term()]) ::
            {:ok, [{struct(), pos_integer()} | nil]} | {:error, Error.t()}
    def fetch(db, schema, ids) do
      with {:ok, rows, _} <- EntiaDB.fetch(db, type(schema), ids) do
        {:ok, Enum.map(rows, &row(schema, &1))}
      end
    end

    @doc "Loads a list of primary keys in one call. Missing rows are nil, in input order."
    @spec get_many(EntiaDB.db(), module(), [term()]) ::
            {:ok, [struct() | nil]} | {:error, Error.t()}
    def get_many(db, schema, ids) do
      with {:ok, rows, _} <- EntiaDB.fetch(db, type(schema), ids) do
        {:ok,
         Enum.map(rows, fn
           nil -> nil
           {key, _, fields} -> load_row(schema, key, fields)
         end)}
      end
    end

    @doc "Struct with this primary key, or `nil`."
    @spec get(EntiaDB.db(), module(), term()) :: struct() | nil
    def get(db, schema, id) do
      case fetch(db, schema, [id]) do
        {:ok, [{struct, _version}]} -> struct
        {:ok, [nil]} -> nil
      end
    end

    @doc "Structs whose indexed field (or ordered field list) equals `value`, with versions."
    @spec find(EntiaDB.db(), module(), atom() | [atom()], term()) ::
            {:ok, [{struct(), pos_integer()}]} | {:error, Error.t()}
    def find(db, schema, field, value) do
      {names, values} =
        if is_list(field),
          do:
            {Enum.map(field, &source(schema, &1)),
             Enum.zip_with(field, value, &dump_value(schema.__schema__(:type, &1), &2))},
          else: {source(schema, field), dump_value(schema.__schema__(:type, field), value)}

      with {:ok, rows, _} <- EntiaDB.find(db, type(schema), names, values) do
        {:ok, Enum.map(rows, &row(schema, &1))}
      end
    end

    @doc "Reads several values of one indexed field in the same generation."
    @spec find_many(EntiaDB.db(), module(), atom(), [term()]) ::
            {:ok, [{struct(), pos_integer()}]} | {:error, Error.t()}
    def find_many(db, schema, field, values) do
      field_type = schema.__schema__(:type, field)
      values = Enum.map(values, &dump_value(field_type, &1))

      with {:ok, rows, _} <- EntiaDB.find_many(db, type(schema), source(schema, field), values) do
        {:ok, Enum.map(rows, &row(schema, &1))}
      end
    end

    @doc "Every struct of a schema, with versions."
    @spec all(EntiaDB.db(), module()) :: {:ok, [{struct(), pos_integer()}]} | {:error, Error.t()}
    def all(db, schema) do
      with {:ok, rows, _} <- EntiaDB.scan(db, type(schema)),
           do: {:ok, Enum.map(rows, &row(schema, &1))}
    end

    defp row(_schema, nil), do: nil

    defp row(schema, {key, version, fields}), do: {load_row(schema, key, fields), version}

    defp load_row(schema, key, fields) do
      [primary_key] = schema.__schema__(:primary_key)
      load(schema, Map.put(fields, source(schema, primary_key), key))
    end

    defp source(schema, field), do: Atom.to_string(schema.__schema__(:field_source, field))

    # ---- Writes -----------------------------------------------------------

    @doc "`EntiaDB.write/2` operation that stores a struct whole."
    @spec put_op(struct(), keyword()) :: tuple()
    def put_op(struct, opts \\ []), do: {:put, identity(struct), dump(struct, opts)}

    @doc "`EntiaDB.write/2` operation that deletes a struct or `{schema, id}`."
    @spec delete_op(struct() | {module(), term()}) :: tuple()
    def delete_op(struct_or_ref), do: {:delete, identity(struct_or_ref)}

    @doc "`EntiaDB.write/2` check: the object still has `version` (`nil`: does not exist)."
    @spec expect(struct() | {module(), term()}, pos_integer() | nil) :: tuple()
    def expect(struct_or_ref, version), do: {:expect, identity(struct_or_ref), version}

    @doc """
    Validates a changeset and creates the object; fails if the key is taken.
    Returns `{:error, changeset}` for invalid data, `{:error, %EntiaDB.Error{}}`
    when EntiaDB refuses the write (for example `:unique_conflict`).
    """
    @spec insert(EntiaDB.db(), Ecto.Changeset.t(), keyword()) ::
            {:ok, struct()} | {:error, Ecto.Changeset.t() | Error.t()}
    def insert(db, %Ecto.Changeset{} = changeset, opts \\ []),
      do: save(db, changeset, :insert, nil, opts)

    @doc "Validates a changeset and replaces the object, if it still has `version`."
    @spec update(EntiaDB.db(), Ecto.Changeset.t(), pos_integer() | nil, keyword()) ::
            {:ok, struct()} | {:error, Ecto.Changeset.t() | Error.t()}
    def update(db, %Ecto.Changeset{} = changeset, version \\ nil, opts \\ []),
      do: save(db, changeset, :update, version, opts)

    @doc "Deletes a struct or `{schema, id}`."
    @spec delete(EntiaDB.db(), struct() | {module(), term()}) :: :ok | {:error, Error.t()}
    def delete(db, struct_or_ref) do
      with {:ok, _} <- EntiaDB.write(db, [delete_op(struct_or_ref)]), do: :ok
    end

    @doc """
    Ensures EntiaDB indexes with `indexes: [:field, [:a, :b]]` and `unique: [...]`.
    Reopening a database reuses matching definitions. Changing uniqueness requires
    a migration and returns `:already_exists`.
    """
    @spec prepare(EntiaDB.db(), module(), keyword()) :: :ok | {:error, Error.t()}
    def prepare(db, schema, opts) do
      specs =
        Enum.map(Keyword.get(opts, :indexes, []), &{&1, false}) ++
          Enum.map(Keyword.get(opts, :unique, []), &{&1, true})

      Enum.reduce_while(specs, :ok, fn {fields, unique}, :ok ->
        names = fields |> List.wrap() |> Enum.map(&source(schema, &1))
        field = if match?([_], names), do: hd(names), else: names

        case EntiaDB.index(db, type(schema), field, unique: unique, if_not_exists: true) do
          {:ok, _, _} -> {:cont, :ok}
          error -> {:halt, error}
        end
      end)
    end

    defp save(db, changeset, action, version, opts) do
      with {:ok, struct} <- Ecto.Changeset.apply_action(changeset, action) do
        check =
          case {action, version} do
            {:insert, _} -> [expect(struct, nil)]
            {:update, nil} -> []
            {:update, v} -> [expect(struct, v)]
          end

        case EntiaDB.write(db, check ++ [put_op(struct, opts)]) do
          {:ok, _} -> {:ok, Ecto.put_meta(struct, state: :loaded)}
          {:error, _} = error -> error
        end
      end
    end
  end
end
