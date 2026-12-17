defmodule EntiaDB.World do
  @moduledoc """
  Selettore riutilizzabile per un mondo. Contiene la chiave e la geometria
  lette dal catalogo con `EntiaDB.world/3`. Non avvia processi e non copia gli
  oggetti. Usarlo con `members`, `snapshot`, `subscribe` e `cache`.

  Le coordinate delle celle sono interi con arrotondamento verso il basso.
  Le celle sono candidate geometriche. L'applicazione applica la distanza
  esatta e i permessi di visibilità.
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

  @doc "Selettore limitato a un tipo nel mondo o in una sua cella."
  @spec of_type(t() | cell(), atom() | String.t()) :: tuple()
  def of_type(%__MODULE__{name: name, key: key}, type), do: {:group, name, key, type}
  def of_type({:world_cell, name, key, cx, cy}, type), do: {:world_cell, name, key, cx, cy, type}

  @doc "Selettore della cella che contiene il punto."
  @spec cell(t(), number(), number()) :: cell()
  def cell(%__MODULE__{cell_size: nil}, _, _), do: raise(ArgumentError, "world has no grid")

  def cell(%__MODULE__{cell_size: size} = world, x, y),
    do: at(world, floor(x / size), floor(y / size))

  @doc """
  Celle del rettangolo che racchiude un cerchio. Verifica il limite prima
  dell'allocazione, così una vista troppo ampia può passare alla panoramica.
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
