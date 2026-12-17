defmodule EntiaDB.Service do
  @moduledoc """
  Servizi e dizionari per gli attori.

  Una sola definizione produce sia il dizionario che l'attore riceve nel
  proprio contesto sia il piano preparato che il database esegue.

      {:ok, 1} =
        EntiaDB.define_service(db, :navigation, [
          %{
            id: "navigation.move",
            action: \"\"\"
            ATOMIC
                REQUIRE $vehicle IS vehicle
                MOVE $vehicle FROM group hub($from) TO group hub($to)
            END
            \"\"\",
            phrases: ["SEND VEHICLE TO HUB {id}", "INVIA VEICOLO ALL'HUB {id}"],
            slots: %{id: {:to, :integer}},
            context: [:vehicle, :from],
            examples: ["SEND VEHICLE TO HUB 13"]
          }
        ])

      {:ok, dictionary} = EntiaDB.dictionary(db, :navigation)
      # %{action_ids: ["navigation.move"], keywords: ["SEND", "VEHICLE", "TO", "HUB", ...],
      #   slots: ["id"], examples: ["SEND VEHICLE TO HUB 13"]}

      {:ok, request} = EntiaDB.Service.resolve(db, :navigation, "SEND VEHICLE TO HUB 13")
      {:ok, ^request} = EntiaDB.Service.resolve(db, :navigation, {"navigation.move", %{id: 13}})
      {:ok, nil, revision} = EntiaDB.Service.execute(db, :navigation, request, vehicle: ref, from: 12)

  ## Definizione di un'azione

    * `:id` — identificatore dell'azione, unico nel servizio.
    * `:action` — testo EAL o AST strutturato, preparato alla definizione.
    * `:phrases` — frasi riconosciute. Le parole sono parole chiave, confrontate
      senza distinguere maiuscole e minuscole; `{nome}` è uno slot.
      Ogni frase contiene tutti gli slot dichiarati, una volta ciascuno.
    * `:slots` — per ogni slot, `{parametro, tipo}` oppure solo il tipo se il
      parametro ha lo stesso nome. Tipi: `:integer`, `:float`, `:string`.
    * `:context` — parametri forniti dal servizio a ogni esecuzione, per
      esempio il veicolo selezionato. L'attore non li vede.
    * `:examples` — almeno un comando d'esempio. Ogni esempio deve risolversi
      in questa azione, altrimenti la definizione viene rifiutata.

  Slot e contesto devono coprire esattamente i parametri dell'azione.
  Un comando viene rifiutato se nessuna frase corrisponde, se corrisponde a
  più azioni, se un valore non ha il tipo dichiarato o se resta testo in
  eccesso. I valori di tipo stringa possono essere scritti fra doppi apici.

  I servizi sono locali all'istanza salvo `persist: true`. Una definizione
  persistente conserva la versione e le successive ridefinizioni su disco.
  Ridefinire un servizio ne incrementa la versione: le richieste risolte con
  la versione precedente vengono rifiutate con `:stale_request`.
  """

  alias EntiaDB.{Error, Native}
  alias EntiaDB.Service.{Registry, Request}

  defstruct [:name, :version, :actions, :dictionary]

  @type dictionary :: %{
          action_ids: [String.t()],
          keywords: [String.t()],
          slots: [String.t()],
          examples: [String.t()]
        }

  @slot_types [:integer, :float, :string]
  @max_command_bytes 4096
  @int_min -9_223_372_036_854_775_808
  @int_max 9_223_372_036_854_775_807

  # ---- Definizione ----------------------------------------------------

  @doc false
  def define(db, name, actions, opts \\ [])

  def define(db, name, actions, opts) when is_list(actions) and is_list(opts) do
    name = to_string(name)

    with :ok <-
           check(opts in [[], [persist: true], [persist: false]], "expected persist: boolean"),
         {:ok, instance} <- instance(db),
         {:ok, service} <- build(db, name, actions) do
      Registry.put(db, instance, service, opts[:persist])
    end
  end

  def define(_db, _name, _actions, _opts),
    do: error(:invalid_service, "actions and options must be lists")

  defp build(db, name, actions) do
    with :ok <- check(actions != [], "a service needs at least one action"),
         {:ok, compiled} <- compile_all(db, actions),
         :ok <- check_unique_ids(compiled),
         :ok <- check_phrase_conflicts(compiled),
         service = %__MODULE__{name: name, actions: compiled},
         :ok <- check_examples(service) do
      {:ok, %{service | dictionary: build_dictionary(compiled)}}
    end
  end

  # Solo gli atomi del linguaggio hanno bisogno di sopravvivere come tali.
  # I nomi dell'applicazione restano stringhe, anche su una BEAM nuova.
  @tags ~w(eal atomic validate simulate require create get update delete set remove increase decrease join leave move link unlink send emit return return_ref as param object field group lit id not neg is exists in == != < <= > >= + - * / and or)a
  defp portable(x) when x in [true, false, nil] or x in @tags, do: x
  defp portable(x) when is_atom(x), do: Atom.to_string(x)

  defp portable(x) when is_tuple(x),
    do: x |> Tuple.to_list() |> Enum.map(&portable/1) |> List.to_tuple()

  defp portable(x) when is_list(x), do: Enum.map(x, &portable/1)
  defp portable(x) when is_map(x), do: Map.new(x, fn {k, v} -> {portable(k), portable(v)} end)
  defp portable(x), do: x

  @doc false
  def encode(service) do
    specs =
      for a <- service.actions do
        %{
          id: a.id,
          action: portable(a.source),
          slots: a.slots,
          context: a.context,
          examples: a.examples,
          phrases: Enum.map(a.phrases, & &1.text)
        }
      end

    Base.encode64(:erlang.term_to_binary({1, specs}))
  end

  @doc false
  def reload(db) do
    with {:ok, instance} <- instance(db),
         {:ok, services, _} <- EntiaDB.command(db, {:services}) do
      Enum.reduce_while(services, :ok, fn entry, :ok -> load_service(db, instance, entry) end)
    end
  end

  defp load_service(db, instance, {name, version, data}) do
    with {:ok, actions} <- decode(data),
         {:ok, service} <- build(db, name, actions) do
      :ok = Registry.load(instance, %{service | version: version})
      {:cont, :ok}
    else
      error -> {:halt, error}
    end
  end

  defp decode(data) do
    case :erlang.binary_to_term(Base.decode64!(data), [:safe]) do
      {1, actions} when is_list(actions) -> {:ok, actions}
      _ -> error(:invalid_service, "unsupported service format")
    end
  rescue
    ArgumentError -> error(:invalid_service, "invalid stored service")
  end

  defp compile_all(db, actions) do
    actions
    |> Enum.with_index()
    |> Enum.reduce_while({:ok, []}, fn {spec, index}, {:ok, acc} ->
      case compile_action(db, spec) do
        {:ok, action} -> {:cont, {:ok, [action | acc]}}
        {:error, %Error{} = e} -> {:halt, {:error, %{e | path: e.path || "actions[#{index}]"}}}
      end
    end)
    |> case do
      {:ok, compiled} -> {:ok, Enum.reverse(compiled)}
      error -> error
    end
  end

  defp compile_action(db, spec) when is_map(spec) or is_list(spec) do
    spec = Map.new(spec)

    with {:ok, id} <- fetch_string(spec, :id),
         {:ok, slots} <- compile_slots(Map.get(spec, :slots, %{})),
         {:ok, phrases} <- compile_phrases(Map.get(spec, :phrases), slots, id),
         {:ok, context} <- compile_context(Map.get(spec, :context, [])),
         {:ok, examples} <- compile_examples(Map.get(spec, :examples), id),
         {:ok, plan} <- prepare(db, Map.get(spec, :action), id),
         :ok <- check_params(plan, slots, context, id) do
      {:ok,
       %{
         id: id,
         plan: plan,
         source: Map.fetch!(spec, :action),
         phrases: phrases,
         slots: slots,
         context: context,
         examples: examples
       }}
    end
  end

  defp compile_action(_db, _spec), do: error(:invalid_service, "an action must be a map")

  defp fetch_string(spec, key) do
    case Map.get(spec, key) do
      value when is_binary(value) and value != "" ->
        {:ok, value}

      value when is_atom(value) and value not in [nil, true, false] ->
        {:ok, Atom.to_string(value)}

      _ ->
        error(:invalid_service, "`#{key}` must be a non-empty string")
    end
  end

  defp compile_slots(slots) when is_map(slots) or is_list(slots) do
    Enum.reduce_while(slots, {:ok, %{}}, fn
      {slot, spec}, {:ok, acc} ->
        {param, type} =
          case spec do
            {param, type} -> {param, type}
            type -> {slot, type}
          end

        cond do
          type not in @slot_types ->
            {:halt, error(:invalid_service, "slot `#{slot}` has unknown type #{inspect(type)}")}

          not valid_name?(slot) or not valid_name?(param) ->
            {:halt, error(:invalid_service, "slot and parameter names must be words")}

          Map.has_key?(acc, to_string(slot)) ->
            {:halt, error(:invalid_service, "slot `#{slot}` declared twice")}

          true ->
            {:cont, {:ok, Map.put(acc, to_string(slot), {to_string(param), type})}}
        end

      _other, _acc ->
        {:halt, error(:invalid_service, "slots must be a map of slot => type")}
    end)
  end

  defp compile_slots(_), do: error(:invalid_service, "slots must be a map of slot => type")

  defp valid_name?(name) when is_atom(name) or is_binary(name),
    do: Regex.match?(~r/^[A-Za-z_][A-Za-z0-9_]*$/, to_string(name))

  defp valid_name?(_), do: false

  defp compile_phrases(phrases, slots, id) when is_list(phrases) and phrases != [] do
    Enum.reduce_while(phrases, {:ok, []}, fn phrase, {:ok, acc} ->
      case compile_phrase(phrase, slots, id) do
        {:ok, compiled} -> {:cont, {:ok, acc ++ [compiled]}}
        error -> {:halt, error}
      end
    end)
  end

  defp compile_phrases(_, _slots, id),
    do: error(:invalid_service, "action `#{id}` needs at least one phrase")

  defp compile_phrase(phrase, slots, id) when is_binary(phrase) do
    tokens =
      phrase
      |> String.split()
      |> Enum.map(fn token ->
        case Regex.run(~r/^\{([A-Za-z_][A-Za-z0-9_]*)\}$/, token) do
          [_, slot] -> {:slot, slot}
          nil -> {:word, String.upcase(token)}
        end
      end)

    phrase_slots = for {:slot, s} <- tokens, do: s
    words = for {:word, w} <- tokens, do: w

    cond do
      words == [] ->
        error(:invalid_service, "phrase #{inspect(phrase)} of `#{id}` needs at least one keyword")

      Enum.any?(words, &String.contains?(&1, ["{", "}", "\""])) ->
        error(:invalid_service, "phrase #{inspect(phrase)} of `#{id}` has a malformed word")

      Enum.sort(phrase_slots) != Enum.sort(Map.keys(slots)) ->
        error(
          :invalid_service,
          "phrase #{inspect(phrase)} of `#{id}` must contain each declared slot exactly once"
        )

      true ->
        {:ok, %{text: phrase, tokens: tokens}}
    end
  end

  defp compile_phrase(_, _slots, id),
    do: error(:invalid_service, "phrases of `#{id}` must be strings")

  defp compile_context(context) when is_list(context) do
    names = Enum.map(context, &to_string/1)

    cond do
      not Enum.all?(context, &valid_name?/1) ->
        error(:invalid_service, "context entries must be parameter names")

      length(Enum.uniq(names)) != length(names) ->
        error(:invalid_service, "context parameter listed twice")

      true ->
        {:ok, names}
    end
  end

  defp compile_context(_),
    do: error(:invalid_service, "context must be a list of parameter names")

  defp compile_examples(examples, id) when is_list(examples) and examples != [] do
    if Enum.all?(examples, &is_binary/1),
      do: {:ok, examples},
      else: error(:invalid_service, "examples of `#{id}` must be strings")
  end

  defp compile_examples(_, id),
    do: error(:invalid_service, "action `#{id}` needs at least one example")

  defp prepare(db, action, id) when is_binary(action) or is_tuple(action) do
    case EntiaDB.prepare(db, action) do
      {:ok, plan} -> {:ok, plan}
      {:error, %Error{} = e} -> {:error, %{e | message: "action `#{id}`: " <> e.message}}
    end
  end

  defp prepare(_db, _action, id),
    do: error(:invalid_service, "action `#{id}` needs an EAL text or AST")

  defp check_params(plan, slots, context, id) do
    {:ok, %{params: params, mode: mode}} = Native.execute(plan, :info, nil)
    slot_params = for {_slot, {param, _type}} <- slots, do: param
    declared = slot_params ++ context

    cond do
      mode != :execute ->
        error(:invalid_service, "action `#{id}` cannot use VALIDATE or SIMULATE")

      length(Enum.uniq(declared)) != length(declared) ->
        error(:invalid_service, "action `#{id}`: a parameter is both a slot and context")

      MapSet.new(declared) != MapSet.new(Map.keys(params)) ->
        error(
          :invalid_service,
          "action `#{id}`: slots and context must cover exactly the parameters " <>
            inspect(params |> Map.keys() |> Enum.sort())
        )

      Enum.any?(slot_params, &(params[&1] != :value)) ->
        error(:invalid_service, "action `#{id}`: slots can only fill value parameters")

      true ->
        :ok
    end
  end

  defp check_unique_ids(actions) do
    ids = Enum.map(actions, & &1.id)

    case ids -- Enum.uniq(ids) do
      [] -> :ok
      [dup | _] -> error(:invalid_service, "action id `#{dup}` defined twice")
    end
  end

  # Due frasi con le stesse parole chiave e slot dello stesso tipo nelle stesse
  # posizioni sarebbero sempre ambigue. Con tipi diversi decide il valore.
  defp check_phrase_conflicts(actions) do
    shapes =
      for action <- actions,
          phrase <- action.phrases,
          do: {Enum.map(phrase.tokens, &shape(&1, action.slots)), action.id, phrase.text}

    shapes
    |> Enum.group_by(&elem(&1, 0))
    |> Enum.find(fn {_shape, entries} -> length(Enum.uniq_by(entries, &elem(&1, 1))) > 1 end)
    |> case do
      nil ->
        :ok

      {_shape, [{_, a, pa}, {_, b, pb} | _]} ->
        error(
          :invalid_service,
          "phrases #{inspect(pa)} (#{a}) and #{inspect(pb)} (#{b}) always collide"
        )
    end
  end

  defp shape({:word, w}, _slots), do: w
  defp shape({:slot, slot}, slots), do: {:slot, elem(slots[slot], 1)}

  defp check_examples(service) do
    Enum.find_value(service.actions, :ok, fn action ->
      Enum.find_value(action.examples, &check_example(service, action.id, &1))
    end)
  end

  defp check_example(service, id, example) do
    case match(service, example) do
      {:ok, %{action_id: ^id}} -> nil
      {:ok, %{action_id: other}} -> example_error(example, id, "it selects `#{other}`")
      {:error, %Error{message: message}} -> example_error(example, id, message)
    end
  end

  defp example_error(example, id, reason),
    do: error(:invalid_service, "example #{inspect(example)} of `#{id}` is invalid: #{reason}")

  defp build_dictionary(actions) do
    tokens = for action <- actions, phrase <- action.phrases, token <- phrase.tokens, do: token

    %{
      action_ids: Enum.map(actions, & &1.id),
      keywords: Enum.uniq(for {:word, w} <- tokens, do: w),
      slots: Enum.uniq(for {:slot, s} <- tokens, do: s),
      examples: Enum.flat_map(actions, & &1.examples)
    }
  end

  # ---- Dizionario ------------------------------------------------------

  @doc false
  def dictionary(db, name) do
    with {:ok, service} <- lookup(db, name), do: {:ok, service.dictionary}
  end

  # ---- Risoluzione -----------------------------------------------------

  @doc """
  Risolve un comando testuale, per esempio `"SEND VEHICLE TO HUB 13"`, oppure una
  richiesta strutturata `{action_id, slot}` con gli slot del dizionario,
  per esempio `{"navigation.move", %{id: 13}}`.

  Le due forme equivalenti producono la stessa `EntiaDB.Service.Request`.
  """
  @spec resolve(EntiaDB.db(), atom() | String.t(), String.t() | {String.t(), map() | keyword()}) ::
          {:ok, Request.t()} | {:error, Error.t()}
  def resolve(db, name, command) do
    with {:ok, service} <- lookup(db, name) do
      case command do
        text when is_binary(text) -> match(service, text)
        {action_id, slots} -> structured(service, to_string(action_id), slots)
        _ -> error(:invalid_command, "a command is a string or {action_id, slots}")
      end
    end
  end

  @doc """
  Esegue una richiesta risolta con il piano preparato dell'azione.

  `context` fornisce esattamente i parametri dichiarati in `:context`,
  per esempio il veicolo selezionato. Restituisce lo stesso risultato di
  `EntiaDB.execute/3`.
  """
  @spec execute(EntiaDB.db(), atom() | String.t(), Request.t(), map() | keyword()) ::
          {:ok, EntiaDB.result(), EntiaDB.revision()} | {:error, Error.t()}
  def execute(db, name, %Request{} = request, context \\ %{}) do
    with {:ok, service} <- lookup(db, name),
         :ok <- check_request(service, request),
         {:ok, action} <- find_action(service, request.action_id),
         {:ok, context} <- context_params(action, context) do
      EntiaDB.execute(db, action.plan, Map.merge(context, request.params))
    end
  end

  defp check_request(service, request) do
    cond do
      request.service != service.name ->
        error(:invalid_command, "the request belongs to service `#{request.service}`")

      request.version != service.version ->
        error(
          :stale_request,
          "the request was resolved with version #{request.version}, current is #{service.version}"
        )

      true ->
        :ok
    end
  end

  defp context_params(action, context) when is_map(context) or is_list(context) do
    given = Map.new(context, fn {k, v} -> {to_string(k), v} end)
    keys = Map.keys(given)

    cond do
      map_size(given) != Enum.count(context) ->
        error(:invalid_command, "context parameter given twice")

      (missing = action.context -- keys) != [] ->
        error(:missing_context, "missing context: #{Enum.join(missing, ", ")}")

      (extra = keys -- action.context) != [] ->
        error(:invalid_command, "unexpected context: #{Enum.join(extra, ", ")}")

      true ->
        {:ok, given}
    end
  end

  defp context_params(_action, _context), do: error(:invalid_command, "context must be a map")

  defp structured(service, action_id, slots) when is_map(slots) or is_list(slots) do
    with {:ok, action} <- find_action(service, action_id),
         {:ok, given} <- validate_slots(action, slots),
         {:ok, params} <- cast_slots(action, given) do
      {:ok, request(service, action.id, params)}
    end
  end

  defp structured(_service, _id, _slots), do: error(:invalid_slot, "slots must be a map")

  defp validate_slots(action, slots) do
    given = Map.new(slots, fn {k, v} -> {to_string(k), v} end)
    declared = Map.keys(action.slots)
    keys = Map.keys(given)

    cond do
      map_size(given) != Enum.count(slots) ->
        error(:invalid_slot, "slot given twice")

      (missing = declared -- keys) != [] ->
        error(:invalid_slot, "missing slot: #{Enum.join(missing, ", ")}")

      (extra = keys -- declared) != [] ->
        error(:invalid_slot, "unknown slot: #{Enum.join(extra, ", ")}")

      true ->
        {:ok, given}
    end
  end

  defp cast_slots(action, given) do
    Enum.reduce_while(given, {:ok, %{}}, fn {slot, value}, {:ok, acc} ->
      {param, type} = action.slots[slot]

      case cast_value(type, value) do
        {:ok, v} -> {:cont, {:ok, Map.put(acc, param, v)}}
        :error -> {:halt, slot_type_error(slot, type)}
      end
    end)
  end

  defp find_action(service, action_id) do
    case Enum.find(service.actions, &(&1.id == action_id)) do
      nil -> error(:unknown_action, "service `#{service.name}` has no action `#{action_id}`")
      action -> {:ok, action}
    end
  end

  defp match(service, text) do
    with {:ok, tokens} <- tokenize(text) do
      results =
        for action <- service.actions,
            phrase <- action.phrases,
            result <- [match_phrase(phrase.tokens, tokens, action.slots, %{})],
            result != :nomatch,
            do: {action.id, result}

      requests = for {id, {:ok, params}} <- results, uniq: true, do: {id, params}

      case requests do
        [{id, params}] ->
          {:ok, request(service, id, params)}

        [] ->
          match_error(service, text, results)

        many ->
          ids = many |> Enum.map(&elem(&1, 0)) |> Enum.uniq() |> Enum.join(", ")
          error(:ambiguous_command, "#{inspect(text)} matches more than one action: #{ids}")
      end
    end
  end

  defp match_error(service, text, results) do
    case Enum.find(results, &match?({_, {:type_error, _, _}}, &1)) do
      {_, {:type_error, slot, type}} ->
        slot_type_error(slot, type)

      nil ->
        error(:unknown_command, "no phrase of service `#{service.name}` matches #{inspect(text)}")
    end
  end

  defp match_phrase([], [], _slots, params), do: {:ok, params}
  defp match_phrase([], _rest, _slots, _params), do: :nomatch
  defp match_phrase(_rest, [], _slots, _params), do: :nomatch

  defp match_phrase([{:word, w} | pt], [{:bare, t} | ct], slots, params) do
    if String.upcase(t) == w, do: match_phrase(pt, ct, slots, params), else: :nomatch
  end

  defp match_phrase([{:word, _} | _], [{:quoted, _} | _], _slots, _params), do: :nomatch

  defp match_phrase([{:slot, slot} | pt], [token | ct], slots, params) do
    {param, type} = slots[slot]

    case cast_token(type, token) do
      {:ok, value} ->
        case match_phrase(pt, ct, slots, Map.put(params, param, value)) do
          :nomatch -> :nomatch
          other -> other
        end

      :error ->
        # Il valore non ha il tipo dichiarato: la frase corrisponderebbe solo
        # se il resto coincide, e allora l'errore è sul valore.
        case match_phrase(pt, ct, slots, params) do
          {:ok, _} -> {:type_error, slot, type}
          other -> other
        end
    end
  end

  defp tokenize(text) do
    cond do
      byte_size(text) > @max_command_bytes ->
        error(:invalid_command, "commands are limited to #{@max_command_bytes} bytes")

      not String.valid?(text) ->
        error(:invalid_command, "commands must be valid UTF-8")

      true ->
        tokens =
          Regex.scan(~r/"((?:[^"\\]|\\.)*)"|(\S+)/u, text)
          |> Enum.map(fn
            [_, quoted] -> {:quoted, Regex.replace(~r/\\(.)/u, quoted, "\\1")}
            [_, "", bare] -> {:bare, bare}
          end)

        if Enum.any?(tokens, &(match?({:bare, _}, &1) and String.contains?(elem(&1, 1), "\""))) do
          error(:invalid_command, "unterminated or misplaced quote")
        else
          {:ok, tokens}
        end
    end
  end

  defp cast_token(:string, {_kind, value}), do: {:ok, value}
  defp cast_token(_type, {:quoted, _}), do: :error

  defp cast_token(:integer, {:bare, text}) do
    case Integer.parse(text) do
      {i, ""} -> cast_value(:integer, i)
      _ -> :error
    end
  end

  defp cast_token(:float, {:bare, text}) do
    case Float.parse(text) do
      {f, ""} -> {:ok, f}
      _ -> :error
    end
  end

  defp cast_value(:integer, i) when is_integer(i) and i >= @int_min and i <= @int_max,
    do: {:ok, i}

  defp cast_value(:float, x) when is_number(x), do: {:ok, x / 1}
  defp cast_value(:string, s) when is_binary(s), do: {:ok, s}
  defp cast_value(_type, _value), do: :error

  defp slot_type_error(slot, type), do: error(:invalid_slot, "slot `#{slot}` must be #{type}")

  defp request(service, action_id, params) do
    %Request{
      service: service.name,
      version: service.version,
      action_id: action_id,
      params: params
    }
  end

  # ---- Supporto --------------------------------------------------------

  defp lookup(db, name) do
    name = to_string(name)

    with {:ok, instance} <- instance(db) do
      case Registry.fetch(instance, name) do
        {:ok, service} -> {:ok, service}
        :error -> error(:unknown_service, "service `#{name}` is not defined")
      end
    end
  end

  defp instance(db) do
    case Native.execute(db, :instance, nil) do
      {:ok, instance} -> {:ok, instance}
      {:error, details} -> {:error, Error.from_native(details)}
    end
  end

  @doc false
  def forget(db) do
    case Native.execute(db, :instance, nil) do
      {:ok, instance} -> Registry.drop(instance)
      _closed -> :ok
    end
  end

  defp check(true, _message), do: :ok
  defp check(false, message), do: error(:invalid_service, message)

  defp error(code, message), do: {:error, %Error{code: code, phase: :service, message: message}}
end
