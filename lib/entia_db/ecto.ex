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

    Define `def __entia_maps__, do: :etf` to store every `:map` and
    `{:array, :map}` field as ETF with the values JSON would give back:
    string keys, and dates as text. Reads skip the JSON parser and the application sees no difference. Rules and
    indexes cannot look inside such a field, as they cannot with JSON text.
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
        Keyword.get_lazy(opts, :etf, fn -> etf_fields(schema) end)

      unless is_list(raw) and
               Enum.all?(raw, &(&1 in fields and &1 not in schema.__schema__(:primary_key))) do
        raise ArgumentError, "etf must list non-primary-key schema fields"
      end

      for field <- fields,
          value <- [Map.fetch!(struct, field)],
          value != nil,
          into: %{} do
        {source(schema, field), stored(schema, field, value, raw)}
      end
    end

    @doc "Struct of `schema` from EntiaDB fields."
    @spec load(module(), map()) :: struct()
    def load(schema, fields) do
      {blank, plan} = loader(schema)

      Enum.reduce(plan, blank, fn {field, source, type}, record ->
        case fields do
          %{^source => stored} when stored != nil -> %{record | field => load_value(type, stored)}
          _ -> record
        end
      end)
    end

    # What a load needs to know about a schema, computed once per compiled
    # version of the module: a code reload replaces it.
    defp loader(schema) do
      version = schema.module_info(:md5)

      case :persistent_term.get({__MODULE__, schema}, nil) do
        {^version, loader} ->
          loader

        _ ->
          plan =
            for field <- schema.__schema__(:fields),
                do: {field, source(schema, field), schema.__schema__(:type, field)}

          loader = {schema |> struct() |> Ecto.put_meta(state: :loaded), plan}
          :persistent_term.put({__MODULE__, schema}, {version, loader})
          loader
      end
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

    def load_value(:utc_datetime_usec, stored) when is_integer(stored),
      do: DateTime.from_unix!(stored, :microsecond)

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

    @doc """
    Read typed records through the current transaction, retaining original revisions.
    A newly staged record has a nil revision. Missing and deleted keys return nil.
    """
    @spec read(EntiaDB.db(), module(), [term()], ([term()] -> term()) | nil) ::
            {:ok, [{struct(), EntiaDB.revision() | nil} | nil]} | {:error, Error.t()}
    def read(db, schema, ids, loader \\ nil) do
      read(db, schema, ids, loader, nil)
    end

    defp read(db, schema, ids, loader, since) do
      same_database!(db)
      pending = EntiaDB.Transaction.pending(schema)
      first = &EntiaDB.Transaction.first(schema, &1)

      keys =
        ids |> Enum.uniq() |> Enum.reject(&(Map.has_key?(pending, &1) or first.(&1) != nil))

      # Before the load, which remembers its own results.
      seen = Map.new(ids, &{&1, first.(&1)})

      with {:ok, fresh} <- read_fresh(schema, keys, load_keys(db, schema, loader), since) do
        {:ok, Enum.map(ids, &visible(&1, pending, seen[&1], fresh))}
      end
    end

    defp load_keys(db, schema, nil), do: &fetch_rows(db, schema, &1)

    defp load_keys(_db, _schema, loader),
      do: fn keys -> with {:ok, rows} <- loader.(keys), do: {:ok, rows, nil} end

    defp read_fresh(_schema, [], _loader, _since), do: {:ok, %{}}

    defp read_fresh(schema, keys, loader, since) do
      with {:ok, rows, revision} <- loader.(keys) do
        EntiaDB.Transaction.loaded(revision)

        {:ok,
         Map.new(Enum.zip(keys, rows), fn {id, result} ->
           {record, revision} = result || {nil, nil}
           EntiaDB.Transaction.remember(schema, id, revision, record, since)
           {id, result}
         end)}
      end
    end

    # A pending write wins over the first read, which wins over a new one.
    defp visible(id, pending, original, fresh) do
      case {pending, original} do
        {%{^id => :deleted}, _} -> nil
        {%{^id => record}, _} -> {record, original && elem(original, 0)}
        {_, nil} -> fresh[id]
        {_, {_, nil}} -> nil
        {_, {revision, record}} -> {record, revision}
      end
    end

    defp same_database!(db) do
      if EntiaDB.Transaction.database() not in [nil, db],
        do: raise(ArgumentError, "wrong transaction database")
    end

    @doc "Structs with these primary keys and their versions; `nil` for missing ones."
    @spec fetch(EntiaDB.db(), module(), [term()]) ::
            {:ok, [{struct(), pos_integer()} | nil]} | {:error, Error.t()}
    def fetch(db, schema, ids) do
      with {:ok, rows, _} <- fetch_rows(db, schema, ids), do: {:ok, rows}
    end

    defp fetch_rows(db, schema, ids) do
      with {:ok, rows, revision} <- EntiaDB.fetch(db, type(schema), ids) do
        {:ok, Enum.map(rows, &row(schema, &1)), revision}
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
      with {:ok, rows, _} <- find_rows(db, schema, field, value), do: {:ok, rows}
    end

    defp find_rows(db, schema, field, value) do
      {names, values} =
        if is_list(field),
          do:
            {Enum.map(field, &source(schema, &1)),
             Enum.zip_with(field, value, &dump_value(schema.__schema__(:type, &1), &2))},
          else: {source(schema, field), dump_value(schema.__schema__(:type, field), value)}

      with {:ok, rows, revision} <- EntiaDB.find(db, type(schema), names, values) do
        {:ok, Enum.map(rows, &row(schema, &1)), revision}
      end
    end

    @doc """
    Read an ordered composite index, decoding records in bounded pages. Pending
    updates are merged by their new index values, including entries moved into
    or out of the range. Consume the stream inside the calling transaction.

    The first page of the index is read at once, the rest only if the stream
    gets that far. If another commit changes the part already consumed, the transaction conflicts. Under
    `EntiaDB.Transaction.observe/1`, or outside a transaction, records that
    left the range in the meantime are skipped.
    """
    @spec stream_range(EntiaDB.db(), module(), [atom()], list(), list(), keyword()) ::
            {:ok, Enumerable.t()} | {:error, Error.t()}
    def stream_range(db, schema, fields, lower, upper, opts \\ []) do
      alias EntiaDB.Transaction
      same_database!(db)
      types = Enum.map(fields, &schema.__schema__(:type, &1))
      encode = fn values -> Enum.zip_with(types, values, &dump_value/2) end
      {lo, hi} = {encode.(lower), encode.(upper)}
      names = Enum.map(fields, &source(schema, &1))
      bounds = Keyword.take(opts, [:include_min, :include_max])
      direction = Keyword.get(opts, :order, :asc)

      size = Keyword.get(opts, :page_size, 128)

      range = fn limit ->
        opts = bounds ++ [order: direction, limit: limit]
        range_keys(db, type(schema), [names, lo, hi], opts)
      end

      # One extra key tells whether the first page is the whole range.
      with {:ok, first, revision} <- range.(size + 1) do
        pending = Transaction.pending(schema)
        values = &index_values(&1, fields, types)
        inside = &inside?(values.(&1), lo, hi, bounds)
        inside_row = fn {row, _} -> inside.(row) end
        {min, max} = {bounds[:include_min] != false, bounds[:include_max] != false}
        query = {:range, names, lo, hi, min, max, direction == :desc}
        if first == [], do: consume_range(schema, query, revision).(0, nil, true)

        # Each traversal owns its check. Taking a shorter prefix on a
        # second pass must preserve the pages read during the first.
        rows =
          first
          |> range_pages(size, range)
          |> Stream.transform(
            fn -> {0, consume_range(schema, query, revision)} end,
            fn {page, last?}, {count, consumed} ->
              count = count + length(page)
              consumed.(count, List.last(page), last?)
              ids = Enum.reject(page, &Map.has_key?(pending, &1))
              records = range_records(db, schema, ids, revision, opts[:loader])
              {Enum.filter(records, inside_row), {count, consumed}}
            end,
            fn _ -> :ok end
          )

        case staged_range(schema, pending, inside, values, direction) do
          [] -> {:ok, rows}
          staged -> {:ok, merge_ordered(rows, staged, values, direction)}
        end
      end
    end

    defp index_values(row, fields, types),
      do: Enum.zip_with(fields, types, &dump_value(&2, Map.fetch!(row, &1)))

    defp range_records(db, schema, ids, revision, loader) do
      # A custom loader can return older records: check them one by one.
      {:ok, records} = read(db, schema, ids, loader, if(!loader, do: revision))
      Enum.reject(records, &is_nil/1)
    end

    defp range_keys(db, type, bounds, opts) do
      [names, lower, upper] = Enum.map(bounds, &scalar/1)

      with {:ok, found, revision} <-
             EntiaDB.range_revision(db, type, names, lower, upper, opts),
           do: {:ok, Enum.map(found, &elem(&1, 2)), revision}
    end

    # `{keys, last?}` pages. Taking the head of a long range must not read all
    # of it: the other keys are read only when the stream gets past page one.
    defp range_pages(first, size, _range) when length(first) <= size,
      do: if(first == [], do: [], else: [{first, true}])

    defp range_pages(first, size, range) do
      head = Enum.take(first, size)

      rest =
        Stream.resource(
          fn -> remaining_keys(head, size, range) end,
          fn
            :done ->
              {:halt, :done}

            # Even without more keys, this page marks the end as read.
            keys ->
              {page, rest} = Enum.split(keys, size)
              {[{page, rest == []}], if(rest == [], do: :done, else: rest)}
          end,
          fn _ -> :ok end
        )

      Stream.concat([{head, false}], rest)
    end

    defp remaining_keys(head, size, range) do
      {:ok, keys, _} = range.(nil)
      {prefix, rest} = Enum.split(keys, size)

      cond do
        prefix == head ->
          rest

        EntiaDB.Transaction.validating?() ->
          EntiaDB.Transaction.rollback(%Error{
            code: :revision_conflict,
            phase: :execute,
            message: "a range changed while it was being read"
          })

        true ->
          keys -- head
      end
    end

    # The commit checks the entries up to the last page read, or the whole
    # range once the stream has reached its end.
    defp consume_range(schema, query, revision) do
      EntiaDB.Transaction.loaded(revision)
      ref = make_ref()

      fn count, last, last? ->
        limit = if last?, do: nil, else: count
        check = {:members, type(schema), query, count, last, limit, revision}
        EntiaDB.Transaction.advance(ref, fn -> check end)
      end
    end

    defp staged_range(schema, pending, inside, values, direction) do
      entries =
        for {id, row} <- pending, row != :deleted, inside.(row) do
          {revision, _} = EntiaDB.Transaction.first(schema, id) || {nil, nil}
          {{values.(row), id}, {row, revision}}
        end

      Enum.sort_by(entries, &elem(&1, 0), direction)
    end

    # Missing values are not indexed.
    defp inside?(index, lo, hi, bounds) do
      nil not in index and
        (index > lo or (index == lo and Keyword.get(bounds, :include_min, true))) and
        (index < hi or (index == hi and Keyword.get(bounds, :include_max, true)))
    end

    defp scalar([single]), do: single
    defp scalar(list), do: list

    defp merge_ordered(rows, staged, values, direction) do
      rows
      |> Stream.concat([:end])
      |> Stream.transform(staged, fn
        :end, rest ->
          {Enum.map(rest, &elem(&1, 1)), []}

        {row, _} = current, rest ->
          position = {values.(row), key(row)}
          {first, tail} = Enum.split_while(rest, &precedes?(elem(&1, 0), position, direction))
          {Enum.map(first, &elem(&1, 1)) ++ [current], tail}
      end)
    end

    defp precedes?(a, b, :desc), do: a > b
    defp precedes?(a, b, _asc), do: a < b

    @doc "Read an exact index through the current transaction, including relationship moves."
    @spec indexed(EntiaDB.db(), module(), keyword(), function() | nil) ::
            {:ok, [{struct(), EntiaDB.revision() | nil}]} | {:error, Error.t()}
    def indexed(db, schema, filters, instrument \\ nil) do
      {fields, values} = Enum.unzip(filters)

      load = fn ->
        case filters do
          [{key, value}] -> find_rows(db, schema, key, value)
          _ -> find_rows(db, schema, fields, values)
        end
      end

      matches = fn row ->
        Enum.all?(filters, fn {key, value} -> equal?(Map.fetch!(row, key), value) end)
      end

      select(db, schema, {in_query(schema, fields, [values]), nil}, load, matches, instrument)
    end

    @doc "Read multiple keys of one index, overlaying staged relationship changes."
    @spec indexed_many(EntiaDB.db(), module(), atom(), [term()], function() | nil) ::
            {:ok, [{struct(), EntiaDB.revision() | nil}]} | {:error, Error.t()}
    def indexed_many(db, schema, field, values, instrument \\ nil) do
      values = Enum.uniq(values)
      keys = MapSet.new(values)

      select(
        db,
        schema,
        {in_query(schema, [field], Enum.map(values, &[&1])), nil},
        fn -> find_many_rows(db, schema, field, values) end,
        &MapSet.member?(keys, Map.fetch!(&1, field)),
        instrument
      )
    end

    defp in_query(schema, fields, tuples) do
      types = Enum.map(fields, &schema.__schema__(:type, &1))
      values = Enum.map(tuples, &Enum.zip_with(types, &1, fn t, v -> dump_value(t, v) end))
      {:in, Enum.map(fields, &source(schema, &1)), values}
    end

    @doc """
    One page of an EAL query as structs: `{:ok, %{rows: structs, next: next}}`.

    Like `EntiaDB.page/4`, with the clauses that follow the type:

        EntiaDB.Ecto.page(db, Order, "WHERE state = $s ORDER BY total DESC", %{s: "open"})

    Parameters are converted like fields with `dump_value/2` when they are dates,
    decimals or other structs. Reads the committed state: writes pending in an
    `EntiaDB.Transaction` are not included.
    """
    @spec page(EntiaDB.db(), module(), String.t(), map() | keyword(), keyword()) ::
            {:ok, %{rows: [struct()], next: String.t() | nil}} | {:error, Error.t()}
    def page(db, schema, clauses \\ "", params \\ %{}, opts \\ []) do
      with {:ok, page} <- EntiaDB.page(db, get(schema, clauses), scalars(params), opts),
           do: {:ok, %{page | rows: Enum.map(page.rows, &from_page(schema, &1))}}
    end

    @doc "Lazy stream of structs, one page at a time. See `page/5` and `EntiaDB.stream/4`."
    @spec stream(EntiaDB.db(), module(), String.t(), map() | keyword(), keyword()) ::
            Enumerable.t()
    def stream(db, schema, clauses \\ "", params \\ %{}, opts \\ []) do
      db
      |> EntiaDB.stream(get(schema, clauses), scalars(params), opts)
      |> Stream.map(&from_page(schema, &1))
    end

    defp get(schema, clauses), do: "GET #{type(schema)} #{clauses}"

    defp from_page(schema, row) do
      {key, fields} = Map.pop!(row, "id")
      load_row(schema, key, fields)
    end

    defp scalars(params), do: Map.new(params, fn {k, v} -> {k, scalar_param(v)} end)
    defp scalar_param(%DateTime{} = v), do: timestamp(v)
    defp scalar_param(%NaiveDateTime{} = v), do: timestamp(v)
    defp scalar_param(%_{} = v), do: jsonable(v)
    defp scalar_param(v), do: v

    @doc "Bound a type scan, including pending inserts and skipping pending deletes."
    @spec scan(EntiaDB.db(), module(), pos_integer()) ::
            {:ok, [{struct(), EntiaDB.revision() | nil}]} | {:error, Error.t()}
    def scan(db, schema, limit) when is_integer(limit) and limit > 0 do
      size = limit + map_size(EntiaDB.Transaction.pending(schema))

      load = fn ->
        with {:ok, rows, revision} <- EntiaDB.scan(db, type(schema), size),
             do: {:ok, Enum.map(rows, &row(schema, &1)), revision}
      end

      with {:ok, rows} <- select(db, schema, {:all, size}, load, fn _ -> true end, nil),
           do: {:ok, Enum.take(rows, limit)}
    end

    @doc "Read every typed row, applying the current transaction's writes."
    @spec records(EntiaDB.db(), module(), function() | nil) ::
            {:ok, [{struct(), EntiaDB.revision() | nil}]} | {:error, Error.t()}
    def records(db, schema, instrument \\ nil) do
      select(
        db,
        schema,
        {:all, nil},
        fn -> all_rows(db, schema) end,
        fn _ -> true end,
        instrument
      )
    end

    defp equal?(%DateTime{} = a, %DateTime{} = b), do: DateTime.compare(a, b) == :eq
    defp equal?(a, b) when is_atom(a) and is_binary(b), do: Atom.to_string(a) == b
    defp equal?(a, b), do: a == b

    # `query` is the native check of this read and its limit. One check covers
    # every row the read returned, so they need no check of their own.
    defp select(db, schema, query, load, matches, instrument) do
      alias EntiaDB.Transaction
      same_database!(db)

      read = fn ->
        with {:ok, _, revision} = result <- load_rows(load, instrument) do
          Transaction.loaded(revision)
          result
        end
      end

      ref = {__MODULE__, schema, query}
      results = if query == {:all, nil}, do: read.(), else: Transaction.memo(ref, read)

      with {:ok, rows, revision} <- results do
        since =
          Transaction.track(ref, revision, fn -> members_op(schema, query, rows, revision) end)

        pending = Transaction.pending(schema)
        rows = for {row, version} <- rows, id = key(row), do: {id, version, row}
        rows = Enum.reject(rows, fn {id, _, _} -> Map.has_key?(pending, id) end)

        committed =
          for {version, first} <- Transaction.remember_all(schema, rows, since),
              first && matches.(first),
              do: {first, version}

        staged =
          for {id, record} <- pending,
              record != :deleted,
              matches.(record),
              do: {record, elem(Transaction.first(schema, id) || {nil, nil}, 0)}

        {:ok, committed ++ staged}
      end
    end

    defp members_op(schema, {native, limit}, rows, revision) do
      last = if limit && rows != [], do: rows |> List.last() |> elem(0) |> key()
      {:members, type(schema), native, length(rows), last, limit, revision}
    end

    # An instrument sees `{:ok, rows}`. If it answers without calling the
    # load, its rows belong to no known revision and are read again.
    defp load_rows(load, nil), do: load.()

    defp load_rows(load, instrument) do
      ref = make_ref()

      result =
        instrument.(fn ->
          with {:ok, rows, revision} <- load.() do
            Process.put(ref, revision)
            {:ok, rows}
          end
        end)

      case {result, Process.delete(ref)} do
        {{:ok, _}, nil} -> load.()
        {{:ok, rows}, revision} -> {:ok, rows, revision}
        {error, _} -> error
      end
    end

    @doc "Reads several values of one indexed field in the same generation."
    @spec find_many(EntiaDB.db(), module(), atom(), [term()]) ::
            {:ok, [{struct(), pos_integer()}]} | {:error, Error.t()}
    def find_many(db, schema, field, values) do
      with {:ok, rows, _} <- find_many_rows(db, schema, field, values), do: {:ok, rows}
    end

    defp find_many_rows(db, schema, field, values) do
      field_type = schema.__schema__(:type, field)
      values = Enum.map(values, &dump_value(field_type, &1))

      with {:ok, rows, revision} <-
             EntiaDB.find_many(db, type(schema), source(schema, field), values) do
        {:ok, Enum.map(rows, &row(schema, &1)), revision}
      end
    end

    @doc "Every struct of a schema, with versions."
    @spec all(EntiaDB.db(), module()) :: {:ok, [{struct(), pos_integer()}]} | {:error, Error.t()}
    def all(db, schema) do
      with {:ok, rows, _} <- all_rows(db, schema), do: {:ok, rows}
    end

    defp all_rows(db, schema) do
      with {:ok, rows, revision} <- EntiaDB.scan(db, type(schema)),
           do: {:ok, Enum.map(rows, &row(schema, &1)), revision}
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

    @doc """
    Apply an actor's field changes to a previously read record in this transaction.
    A changeset callback may restrict editable fields. Trusted relationships can
    be assigned directly when no callback is supplied.
    """
    @spec stage(struct(), map(), keyword()) :: {:ok, struct()} | {:error, Ecto.Changeset.t()}
    def stage(%schema{} = row, fields, opts) do
      # An ability can touch another field on this actor in a nested command.
      # Apply this transition to the latest pending row, preserving that work.
      row =
        case Map.get(EntiaDB.Transaction.pending(schema), key(row), row) do
          :deleted -> EntiaDB.Transaction.rollback(:not_found)
          current -> current
        end

      changeset =
        case opts[:changeset] do
          nil -> Ecto.Changeset.change(row, fields)
          fun -> apply(schema, fun, [row, fields])
        end

      with {:ok, updated} <- Ecto.Changeset.apply_action(changeset, :update) do
        if key(updated) != key(row), do: raise(ArgumentError, "record identity changed")
        action = if Map.has_key?(fields, :updated_at), do: :put, else: :update
        {:ok, stage_record(updated, action, opts)}
      end
    end

    @doc """
    Stage a typed record in the current transaction. Inserts generate a missing
    UUID and fill empty timestamps. Updates refresh the modification timestamp.
    A put leaves all three fields alone. The pending copy has the same JSON
    shape as a subsequent read, while opaque columns retain their native types.

    An insert never replaces a record. A key already read or staged aborts with
    `:already_exists`. A key unknown to the transaction is checked at commit,
    which fails with `:revision_conflict`.
    """
    @spec stage_record(struct(), :put | :insert | :update, keyword()) :: struct()
    def stage_record(%schema{} = row, action, opts \\ []) do
      alias EntiaDB.Transaction
      row = stamp(row, action)
      id = key(row) || raise ArgumentError, "#{inspect(schema)} requires a primary key"
      row = if fun = opts[:derive], do: apply(schema, fun, [row]), else: row
      row = Ecto.put_meta(row, state: :loaded)
      ref = {schema, id}
      if action == :insert, do: :ok = Transaction.absent(ref)
      {_, original} = Transaction.first(schema, id) || {nil, nil}
      normalize = opts[:normalize] || (&plain/1)

      pending =
        row
        |> json_changes(original)
        |> Enum.reduce(row, fn field, acc -> Map.update!(acc, field, normalize) end)

      :ok = Transaction.store(ref, pending)
      row
    end

    # JSON columns whose value differs from the first read.
    defp json_changes(%schema{} = row, original) do
      raw = etf_fields(schema)

      for field <- schema.__schema__(:fields),
          field not in raw,
          schema.__schema__(:type, field) in [:map, {:array, :map}],
          is_nil(original) or Map.fetch!(original, field) !== Map.fetch!(row, field),
          do: field
    end

    defp etf_fields(schema) do
      if function_exported?(schema, :__entia_etf_fields__, 0),
        do: schema.__entia_etf_fields__(),
        else: []
    end

    defp stamp(row, :put), do: row

    defp stamp(%schema{} = row, :insert) do
      [field] = schema.__schema__(:primary_key)

      row =
        if is_nil(key(row)) and schema.__schema__(:type, field) in [:binary_id, Ecto.UUID],
          do: Map.put(row, field, Ecto.UUID.generate()),
          else: row

      now = DateTime.utc_now()

      Enum.reduce([:inserted_at, :updated_at], row, fn field, acc ->
        if is_nil(Map.get(acc, field)), do: stamp(acc, field, now), else: acc
      end)
    end

    defp stamp(row, :update), do: stamp(row, :updated_at, DateTime.utc_now())

    defp stamp(%schema{} = row, field, now) do
      case schema.__schema__(:type, field) do
        :utc_datetime ->
          Map.put(row, field, DateTime.truncate(now, :second))

        :naive_datetime ->
          Map.put(row, field, now |> DateTime.to_naive() |> NaiveDateTime.truncate(:second))

        :naive_datetime_usec ->
          Map.put(row, field, DateTime.to_naive(now))

        :utc_datetime_usec ->
          Map.put(row, field, now)

        _ ->
          row
      end
    end

    @doc """
    Encode one replacement against the original revision, patching only changed
    fields. A field set to `nil` is removed from the object. Fields unknown to
    the schema, for example written by an EAL rule, are left alone.
    """
    @spec change_op(struct(), struct() | nil) :: tuple()
    def change_op(row, nil), do: put_op(row)

    def change_op(%schema{} = row, %schema{} = original) do
      if identity(row) != identity(original), do: raise(ArgumentError, "primary key changed")

      raw = etf_fields(schema)

      changed =
        for key <- schema.__schema__(:fields),
            {old, new} = {Map.fetch!(original, key), Map.fetch!(row, key)},
            old !== new,
            do: {key, new}

      {removed, kept} = Enum.split_with(changed, fn {_, value} -> is_nil(value) end)

      fields =
        Map.new(kept, fn {key, value} ->
          {source(schema, key), stored(schema, key, value, raw)}
        end)

      case removed do
        [] ->
          {:patch, identity(row), fields}

        _ ->
          {:patch, identity(row), fields, remove: Enum.map(removed, &source(schema, elem(&1, 0)))}
      end
    end

    defp stored(schema, field, value, raw) do
      type = schema.__schema__(:type, field)

      cond do
        field in raw -> EntiaDB.etf(value)
        type in [:map, {:array, :map}] and etf_maps?(schema) -> EntiaDB.etf(plain(value))
        true -> dump_value(type, value)
      end
    end

    defp etf_maps?(schema),
      do: function_exported?(schema, :__entia_maps__, 0) and schema.__entia_maps__() == :etf

    # The value a JSON column gives back after a round trip.
    defp plain(value) when value in [nil, true, false] or is_number(value) or is_binary(value),
      do: value

    defp plain(%_{} = struct) do
      case jsonable(struct) do
        text when is_binary(text) -> text
        fields -> nulls(fields)
      end
    end

    defp plain(map) when is_map(map),
      do: Map.new(map, fn {k, v} -> {if(is_binary(k), do: k, else: to_string(k)), plain(v)} end)

    defp plain(list) when is_list(list), do: Enum.map(list, &plain/1)
    defp plain(value), do: value |> jsonable() |> nulls()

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
