defmodule EntiaDB.Explanation do
  @moduledoc false
  # Turns a `SIMULATE` result into the map returned by `EntiaDB.explain/3`.

  def build(%{steps: steps} = sim, revision) do
    %{
      result: sim.result,
      revision: revision,
      changes: Enum.map(sim.changes, &explain_change/1),
      steps: Enum.map(steps, &(&1 |> effects() |> Map.put(:failed, &1.failed)))
    }
  end

  def build(sim, revision) do
    sim
    |> effects()
    |> Map.merge(%{revision: revision, subscriptions: sim.subscriptions, basis: sim.basis})
  end

  defp effects(sim) do
    %{
      result: sim.result,
      changes: Enum.map(sim.changes, &explain_change/1),
      rules: sim.fired,
      events: sim.events,
      mail: Enum.map(sim.mail, fn {to, name, delay} -> %{to: to, name: name, after: delay} end),
      schedules: sim.schedules
    }
  end

  defp explain_change(%{object: object, before: before, after: next}) do
    old = before || %{groups: [], fields: %{}}
    new = next || %{groups: [], fields: %{}}

    changed =
      for key <- Enum.uniq(Map.keys(old.fields) ++ Map.keys(new.fields)),
          old.fields[key] != new.fields[key],
          into: %{},
          do: {key, {old.fields[key], new.fields[key]}}

    %{
      object: object,
      action: change_action(before, next),
      fields: changed,
      entered: new.groups -- old.groups,
      exited: old.groups -- new.groups
    }
  end

  defp change_action(nil, _), do: :create
  defp change_action(_, nil), do: :delete
  defp change_action(_, _), do: :update
end
