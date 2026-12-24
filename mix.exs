defmodule EntiaDB.MixProject do
  use Mix.Project

  @version "0.1.0"

  def project do
    [
      app: :entia_db,
      version: @version,
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases(),
      dialyzer: [plt_add_apps: [:mix]],
      description: "Reactive object database for Elixir with a Rust engine",
      docs: [main: "EntiaDB"]
    ]
  end

  def cli do
    [preferred_envs: [check: :test]]
  end

  def application do
    [extra_applications: [:logger, :crypto], mod: {EntiaDB.Application, []}]
  end

  # `mix check` runs format, lint and tests for Rust and Elixir.
  defp aliases do
    [
      check: [
        "format --check-formatted",
        "compile --warnings-as-errors",
        "cmd --cd native cargo fmt --all --check",
        "cmd --cd native cargo clippy --workspace --all-targets -- -D warnings",
        "cmd --cd native cargo test --workspace",
        "test",
        "credo --strict",
        "dialyzer"
      ]
    ]
  end

  defp deps do
    [
      {:rustler, "~> 0.38.0", runtime: false},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false},
      # EntiaDB.Ecto: Ecto schemas as EntiaDB objects (optional).
      {:ecto, "~> 3.12", optional: true}
    ]
  end
end
