defmodule EntiaDB.Page do
  @moduledoc false
  # Pagine e stream di una query EAL. Il piano si prepara una volta sola: per
  # ogni pagina cambia soltanto il segnalibro.
  alias EntiaDB, as: DB
  alias EntiaDB.{Error, Native}

  # Un parametro del testo EAL non può contenere un punto.
  @size :"page.size"
  @after_ :"page.after"

  def page(db, query, params, opts) do
    with {:ok, opts} <- options(opts, 50),
         {:ok, plan} <- prepare(db, query),
         {:ok, given} <- given(params, opts[:size]),
         do: read(db, plan, given, opts[:after])
  end

  def stream(db, query, params, opts) do
    Stream.resource(
      fn ->
        with {:ok, opts} <- options(opts, 500),
             {:ok, plan} <- prepare(db, query),
             {:ok, given} <- given(params, opts[:size]) do
          {plan, given, {:from, opts[:after]}}
        else
          {:error, error} -> raise error
        end
      end,
      fn
        {_, _, :done} = state ->
          {:halt, state}

        {plan, params, {:from, position}} ->
          case read(db, plan, params, position) do
            {:ok, %{rows: rows, next: nil}} -> {rows, {plan, params, :done}}
            {:ok, %{rows: rows, next: next}} -> {rows, {plan, params, {:from, next}}}
            {:error, error} -> raise error
          end
      end,
      fn _ -> :ok end
    )
  end

  defp read(db, plan, params, position) do
    given =
      if is_map(params),
        do: Map.put(params, @after_, position),
        else: [{@after_, position} | params]

    with {:ok, page, _} <- DB.execute(db, plan, given),
         do: {:ok, page}
  end

  defp prepare(db, query) when is_binary(query) do
    case Native.prepare(db, {:page, query, @size, @after_}) do
      {:ok, _} = result -> result
      {:error, details} -> {:error, Error.from_native(details)}
    end
  end

  defp prepare(_, _), do: invalid("expected the text of a GET query")

  defp given(params, _) when is_map_key(params, @size) or is_map_key(params, @after_),
    do: invalid("reserved pagination parameter")

  defp given(params, size) when is_map(params), do: {:ok, Map.put(params, @size, size)}
  defp given(params, size) when is_list(params), do: {:ok, [{@size, size} | params]}
  defp given(_, _), do: invalid("params must be a map or a keyword list")

  defp options(opts, size) do
    {:ok, Keyword.validate!(opts, size: size, after: nil)}
  rescue
    e in ArgumentError -> invalid(Exception.message(e))
  end

  defp invalid(message),
    do: {:error, %Error{code: :invalid_param, phase: :validate, message: message}}
end
