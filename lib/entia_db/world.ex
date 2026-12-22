defmodule EntiaDB.World do
  @moduledoc """
  Reusable selector for a world. Holds the key and geometry read from the catalog
  by `EntiaDB.world/3`. It starts no process and copies no objects. Use it with
  `members`, `snapshot`, `subscribe` and `cache`.

  Cell coordinates are integers rounded down. Cells are geometric candidates: the
  application applies the exact distance and visibility permissions.
  """

  @enforce_keys [:name, :key, :by]
  defstruct [:name, :key, :by, :x, :y, :cell_size]

  @type t :: %__MODULE__{
          name: String.t(),
          key: EntiaDB.key(),
          by: String.t(),
          x: String.t() | nil,
          y: String.t() | nil,
          cell_size: float() | nil
        }

  @type cell :: {:world_cell, String.t(), EntiaDB.key(), integer(), integer()}

  @doc "Selector limited to one type in the world or in one of its cells."
  @spec of_type(t() | cell(), atom() | String.t()) :: tuple()
  def of_type(%__MODULE__{name: name, key: key}, type), do: {:group, name, key, type}
  def of_type({:world_cell, name, key, cx, cy}, type), do: {:world_cell, name, key, cx, cy, type}

  @doc "Selector of the cell that contains the point."
  @spec cell(t(), number(), number()) :: cell()
  def cell(%__MODULE__{cell_size: nil}, _, _), do: raise(ArgumentError, "world has no grid")

  def cell(%__MODULE__{cell_size: size} = world, x, y),
    do: at(world, floor(x / size), floor(y / size))

  @doc """
  Cells of the rectangle around a circle. Checks the limit before allocating, so
  a view that is too wide can switch to an overview.
  """
  @spec cells(t(), number(), number(), number(), pos_integer()) ::
          {:ok, [cell()]} | {:error, :too_many_cells | :no_grid}
  def cells(%__MODULE__{cell_size: nil}, _, _, _, _), do: {:error, :no_grid}

  def cells(%__MODULE__{cell_size: size} = world, x, y, radius, limit)
      when is_number(radius) and radius >= 0 and is_integer(limit) and limit > 0 do
    left = floor((x - radius) / size)
    right = floor((x + radius) / size)
    top = floor((y - radius) / size)
    bottom = floor((y + radius) / size)

    if (right - left + 1) * (bottom - top + 1) > limit do
      {:error, :too_many_cells}
    else
      {:ok, for(cx <- left..right, cy <- top..bottom, do: at(world, cx, cy))}
    end
  end

  defp at(world, cx, cy), do: {:world_cell, world.name, world.key, cx, cy}
end
