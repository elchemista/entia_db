defmodule EntiaDB.Page do
  @moduledoc false
  # Pagine e stream di una query EAL. Il piano si prepara una volta sola: per
  # ogni pagina cambia soltanto il segnalibro.
  alias EntiaDB, as: DB
  alias EntiaDB.Error

  @size "__page_size"
  @after_ "__page_after"

  def page(db, query, params, opts) do
    with {:ok, opts} <- options(opts, 50),
         {:ok, plan} <- prepare(db, query),
         do: read(db, plan, given(params, opts[:size]), opts[:after])
  end

  def stream(db, query, params, opts) do
    Stream.resource(
      fn ->
        with {:ok, opts} <- options(opts, 500),
             {:ok, plan} <- prepare(db, query) do
          {plan, given(params, opts[:size]), {:from, opts[:after]}}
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
    with {:ok, page, _} <- DB.execute(db, plan, Map.put(params, @after_, position)),
         do: {:ok, page}
  end

  # A capo: la query può finire con un commento.
  defp prepare(db, query) when is_binary(query) do
    text = query |> String.trim() |> String.trim_trailing(";")
    DB.prepare(db, text <> "\nPAGE $#{@size} AFTER $#{@after_}")
  end

  defp prepare(_, _), do: invalid("expected the text of a GET query")

  defp given(params, size) do
    params |> Map.new(fn {k, v} -> {to_string(k), v} end) |> Map.put(@size, size)
  end

  defp options(opts, size) do
    {:ok, Keyword.validate!(opts, size: size, after: nil)}
  rescue
    e in ArgumentError -> invalid(Exception.message(e))
  end

  defp invalid(message),
    do: {:error, %Error{code: :invalid_param, phase: :validate, message: message}}
end
