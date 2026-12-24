defmodule Mix.Tasks.Entia.Gen.Migration do
  use Mix.Task
  @shortdoc "Generate an additive EntiaDB catalog migration"
  @moduledoc """
  Run `mix entia.gen.migration add_magic [--dir priv/entia/migrations]`.
  Replace the commented examples with declarations before applying the file.
  """

  @impl true
  def run(args) do
    {opts, args} = OptionParser.parse!(args, strict: [dir: :string])

    unless match?([_], args) and Regex.match?(~r/\A[a-z][a-z0-9_]*\z/, hd(args)),
      do: Mix.raise("Usage: mix entia.gen.migration snake_case_name [--dir PATH]")

    dir = Keyword.get(opts, :dir, "priv/entia/migrations")
    File.mkdir_p!(dir)
    existing = File.ls!(dir)
    version = next_version(DateTime.utc_now(), existing)

    file = Path.join(dir, "#{version}_#{hd(args)}.exs")

    File.write!(
      file,
      """
      # Add only the declarations needed for this change.
      # add_fields :player, mana: {:integer, 0}, spell: {:string, nil}
      # create_object :spell, cost: :integer
      # create_actor :wizard, state: :spell
      """,
      [:exclusive]
    )

    Mix.shell().info("Created #{file}")
  end

  defp next_version(time, files) do
    version = Calendar.strftime(time, "%Y%m%d%H%M%S")

    if Enum.any?(files, &String.starts_with?(&1, version <> "_")) do
      next_version(DateTime.add(time, 1, :second), files)
    else
      version
    end
  end
end
