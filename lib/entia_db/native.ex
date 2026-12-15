defmodule EntiaDB.Native do
  @moduledoc false
  # Interfaccia nativa. Usare `EntiaDB`.

  use Rustler, otp_app: :entia_db, crate: "entia_db_nif", path: "native/entia_db_nif"

  def open(_path, _opts), do: :erlang.nif_error(:nif_not_loaded)
  def fork(_db), do: :erlang.nif_error(:nif_not_loaded)
  def prepare(_db, _action), do: :erlang.nif_error(:nif_not_loaded)
  def try_read(_target, _op, _type, _key), do: :erlang.nif_error(:nif_not_loaded)
  def execute(_target, _action, _params), do: :erlang.nif_error(:nif_not_loaded)
  def subscribe(_db, _selector, _opts), do: :erlang.nif_error(:nif_not_loaded)
  def unsubscribe(_subscription), do: :erlang.nif_error(:nif_not_loaded)
  def close(_db), do: :erlang.nif_error(:nif_not_loaded)
end
