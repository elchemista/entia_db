defmodule EntiaDB.ServiceTest do
  use ExUnit.Case, async: true

  alias EntiaDB.{Error, Ref, Service}
  alias EntiaDB.Service.Request

  @moduletag :tmp_dir

  @move %{
    id: "atlas.move_fleet",
    action: """
    ATOMIC
        REQUIRE $ship IS fleet
        MOVE $ship FROM group sector($from) TO group sector($to)
    END
    """,
    phrases: ["SEND FLEET TO {id}", "INVIA FLOTTA AL SETTORE {id}"],
    slots: %{id: {:to, :integer}},
    context: [:ship, :from],
    examples: ["SEND FLEET TO 13", "INVIA FLOTTA AL SETTORE 42"]
  }

  @refuel %{
    id: "atlas.refuel_fleet",
    action: """
    ATOMIC
        REQUIRE $amount > 0
        INCREASE $ship.fuel BY $amount
        RETURN $ship.fuel
    END
    """,
    phrases: ["REFUEL FLEET WITH {amount}"],
    slots: %{amount: :integer},
    context: [:ship],
    examples: ["REFUEL FLEET WITH 500"]
  }

  setup %{tmp_dir: dir} do
    {:ok, db} = EntiaDB.open(Path.join(dir, "atlas.redb"))

    {:ok, _, _} =
      EntiaDB.execute(db, """
      ATOMIC
          CREATE fleet("F6") WITH fuel = 450
          JOIN fleet("F6") TO group sector(12)
      END
      """)

    {:ok, 1} = EntiaDB.define_service(db, :atlas, [@move, @refuel])
    %{db: db}
  end

  defp f6, do: EntiaDB.object("fleet", "F6")

  test "una chiamata restituisce il dizionario completo", %{db: db} do
    assert {:ok, dictionary} = EntiaDB.dictionary(db, :atlas)

    assert dictionary == %{
             action_ids: ["atlas.move_fleet", "atlas.refuel_fleet"],
             keywords: [
               "SEND",
               "FLEET",
               "TO",
               "INVIA",
               "FLOTTA",
               "AL",
               "SETTORE",
               "REFUEL",
               "WITH"
             ],
             slots: ["id", "amount"],
             examples: ["SEND FLEET TO 13", "INVIA FLOTTA AL SETTORE 42", "REFUEL FLEET WITH 500"]
           }

    # Stessa forma di SpectreKinetic.Dictionary e serializzabile come JSON.
    assert dictionary |> Map.keys() |> Enum.sort() == [:action_ids, :examples, :keywords, :slots]
    assert {:ok, ^dictionary} = EntiaDB.dictionary(db, "atlas")
  end

  test "comando Atlas e richiesta strutturata GIP selezionano la stessa azione", %{db: db} do
    {:ok, from_text} = Service.resolve(db, :atlas, "SEND FLEET TO 13")
    {:ok, italian} = Service.resolve(db, :atlas, "invia flotta al settore 13")
    {:ok, from_gip} = Service.resolve(db, :atlas, {"atlas.move_fleet", %{id: 13}})

    assert from_text == %Request{
             service: "atlas",
             version: 1,
             action_id: "atlas.move_fleet",
             params: %{"to" => 13}
           }

    assert italian == from_text
    assert from_gip == from_text

    {:ok, ship} = EntiaDB.get(db, f6(), ref: true)
    assert {:ok, nil, revision} = Service.execute(db, :atlas, from_text, ship: ship, from: 12)
    assert revision == 2
    assert {:ok, true, 2} = EntiaDB.execute(db, ~s|RETURN fleet("F6") IN group sector(13)|)

    {:ok, refuel} = Service.resolve(db, :atlas, "REFUEL FLEET WITH 50")
    assert {:ok, 500, 3} = Service.execute(db, :atlas, refuel, %{"ship" => f6()})

    # Il piano preparato controlla la versione del riferimento ormai superato.
    assert {:error, %Error{code: :revision_conflict}} =
             Service.execute(db, :atlas, refuel, ship: ship)
  end

  test "atom and string keys cannot silently overwrite a slot or the caller context", %{db: db} do
    for slots <- [%{"id" => 12, id: 13}, [id: 12, id: 13]] do
      assert {:error, %Error{code: :invalid_slot}} =
               Service.resolve(db, :atlas, {"atlas.move_fleet", slots})
    end

    {:ok, request} = Service.resolve(db, :atlas, "SEND FLEET TO 13")

    for context <- [%{"from" => 11, from: 12, ship: f6()}, [from: 11, from: 12, ship: f6()]] do
      assert {:error, %Error{code: :invalid_command}} =
               Service.execute(db, :atlas, request, context)
    end

    assert {:ok, true, _} = EntiaDB.execute(db, ~s|RETURN fleet("F6") IN group sector(12)|)
  end

  test "frasi ambigue, valori fuori tipo, testo in eccesso e contesto mancante", %{db: db} do
    assert {:error, %Error{code: :invalid_slot}} =
             Service.resolve(db, :atlas, "SEND FLEET TO tredici")

    assert {:error, %Error{code: :unknown_command}} =
             Service.resolve(db, :atlas, "SEND FLEET TO 13 NOW")

    assert {:error, %Error{code: :unknown_command}} = Service.resolve(db, :atlas, "SEND FLEET")

    assert {:error, %Error{code: :unknown_command}} =
             Service.resolve(db, :atlas, ~s|SEND "FLEET" TO 13|)

    assert {:error, %Error{code: :invalid_slot}} =
             Service.resolve(db, :atlas, ~s|SEND FLEET TO "13"|)

    assert {:error, %Error{code: :invalid_slot}} =
             Service.resolve(db, :atlas, "SEND FLEET TO 99999999999999999999")

    assert {:error, %Error{code: :invalid_command}} =
             Service.resolve(db, :atlas, ~s|SEND FLEET TO 1"3|)

    assert {:error, %Error{code: :unknown_action}} =
             Service.resolve(db, :atlas, {"atlas.nope", %{}})

    assert {:error, %Error{code: :invalid_slot}} =
             Service.resolve(db, :atlas, {"atlas.move_fleet", %{}})

    assert {:error, %Error{code: :invalid_slot}} =
             Service.resolve(db, :atlas, {"atlas.move_fleet", %{id: 13, extra: 1}})

    assert {:error, %Error{code: :invalid_slot}} =
             Service.resolve(db, :atlas, {"atlas.move_fleet", %{id: "13"}})

    {:ok, request} = Service.resolve(db, :atlas, "SEND FLEET TO 13")

    assert {:error, %Error{code: :missing_context}} =
             Service.execute(db, :atlas, request, ship: f6())

    assert {:error, %Error{code: :invalid_command}} =
             Service.execute(db, :atlas, request, ship: f6(), from: 12, to: 99)

    assert {:error, %Error{code: :unknown_service}} = EntiaDB.dictionary(db, :inventory)

    # Ogni esempio deve essere univoco, ma due frasi possono sovrapporsi in parte:
    # "PUT 5 NOW" corrisponde a entrambe.
    {:ok, 1} =
      EntiaDB.define_service(db, :ambiguous, [
        %{
          id: "a",
          action: "RETURN $x",
          phrases: ["PUT {x} NOW"],
          slots: %{x: :integer},
          examples: ["PUT 3 NOW"]
        },
        %{
          id: "b",
          action: "RETURN $y",
          phrases: ["PUT 5 {y}"],
          slots: %{y: :string},
          examples: ["PUT 5 later"]
        }
      ])

    assert {:error, %Error{code: :ambiguous_command}} =
             Service.resolve(db, :ambiguous, "PUT 5 NOW")

    assert {:ok, %Request{action_id: "a"}} = Service.resolve(db, :ambiguous, "PUT 3 NOW")
    assert {:ok, %Request{action_id: "b"}} = Service.resolve(db, :ambiguous, "PUT 5 later")

    # Una frase che ne contiene sempre un'altra non ha esempi univoci.
    assert {:error, %Error{code: :invalid_service, message: msg}} =
             EntiaDB.define_service(db, :subsumed, [
               %{
                 id: "a",
                 action: "RETURN $x",
                 phrases: ["PUT {x}"],
                 slots: %{x: :integer},
                 examples: ["PUT 1"]
               },
               %{
                 id: "b",
                 action: "RETURN $y",
                 phrases: ["PUT {y}"],
                 slots: %{y: :string},
                 examples: ["PUT x"]
               }
             ])

    assert msg =~ "more than one action"
  end

  test "i valori stringa possono essere fra doppi apici", %{db: db} do
    {:ok, _} =
      EntiaDB.define_service(db, :notes, [
        %{
          id: "notes.rename",
          action: "UPDATE $ship SET name = $name",
          phrases: ["RENAME FLEET {name}"],
          slots: %{name: :string},
          context: [:ship],
          examples: [~s|RENAME FLEET "Stella del Nord"|]
        }
      ])

    {:ok, request} = Service.resolve(db, :notes, ~s|rename fleet "Stella \\"del\\" Nord"|)
    assert request.params == %{"name" => ~s|Stella "del" Nord|}
    {:ok, nil, _} = Service.execute(db, :notes, request, ship: f6())
    assert {:ok, %{"name" => ~s|Stella "del" Nord|}} = EntiaDB.get(db, f6(), fields: [:name])
  end

  test "la definizione viene verificata prima di registrare il servizio", %{db: db} do
    invalid = fn changes -> EntiaDB.define_service(db, :broken, [Map.merge(@move, changes)]) end

    assert {:error, %Error{code: :invalid_service, message: msg}} =
             invalid.(%{examples: ["REFUEL FLEET WITH 1"]})

    assert msg =~ "example"

    assert {:error, %Error{code: :invalid_service}} = invalid.(%{phrases: ["SEND FLEET"]})
    assert {:error, %Error{code: :invalid_service}} = invalid.(%{phrases: ["{id}"]})
    assert {:error, %Error{code: :invalid_service}} = invalid.(%{context: [:ship]})
    assert {:error, %Error{code: :invalid_service}} = invalid.(%{context: [:ship, :from, :to]})
    assert {:error, %Error{code: :invalid_service}} = invalid.(%{slots: %{id: {:to, :date}}})
    assert {:error, %Error{code: :invalid_service}} = invalid.(%{examples: []})

    assert {:error, %Error{code: :invalid_service}} =
             invalid.(%{slots: %{id: {:ship, :integer}}, context: [:from, :to]})

    assert {:error, %Error{code: :syntax_error, position: {2, _}}} =
             invalid.(%{action: "ATOMIC\n MOVE $ship TO\nEND"})

    assert {:error, %Error{code: :invalid_service}} =
             EntiaDB.define_service(db, :broken, [@move, %{@refuel | id: "atlas.move_fleet"}])

    assert {:error, %Error{code: :invalid_service}} =
             EntiaDB.define_service(db, :broken, [
               @move,
               %{@refuel | phrases: ["SEND FLEET TO {amount}"], examples: ["SEND FLEET TO 1"]}
             ])

    assert {:error, %Error{code: :unknown_service}} = EntiaDB.dictionary(db, :broken)
  end

  test "la definizione accetta anche l'AST strutturato", %{db: db} do
    ast =
      {:atomic,
       [
         {:require, {:>, {:param, "amount"}, 0}},
         {:increase, {:field, {:param, "ship"}, "fuel"}, {:param, "amount"}},
         {:return, [{:field, {:param, "ship"}, "fuel"}]}
       ]}

    {:ok, 1} = EntiaDB.define_service(db, :ast, [%{@refuel | action: ast}])
    {:ok, request} = Service.resolve(db, :ast, "REFUEL FLEET WITH 1")
    assert {:ok, 451, _} = Service.execute(db, :ast, request, ship: f6())
  end

  test "una ridefinizione cambia versione e invalida le richieste precedenti", %{db: db} do
    {:ok, old} = Service.resolve(db, :atlas, "REFUEL FLEET WITH 5")
    {:ok, 2} = EntiaDB.define_service(db, :atlas, [@refuel])
    assert {:ok, %{action_ids: ["atlas.refuel_fleet"]}} = EntiaDB.dictionary(db, :atlas)

    assert {:error, %Error{code: :stale_request}} =
             Service.execute(db, :atlas, old, ship: f6())

    {:ok, fresh} = Service.resolve(db, :atlas, "REFUEL FLEET WITH 5")
    assert fresh.version == 2
    assert {:ok, 455, _} = Service.execute(db, :atlas, fresh, ship: f6())
  end

  test "i servizi appartengono all'istanza aperta", %{db: db, tmp_dir: dir} do
    {:ok, ref} = EntiaDB.get(db, f6(), ref: true)
    :ok = EntiaDB.close(db)
    assert {:error, %Error{code: :closed}} = EntiaDB.dictionary(db, :atlas)

    {:ok, db2} = EntiaDB.open(Path.join(dir, "atlas.redb"))
    assert {:error, %Error{code: :unknown_service}} = EntiaDB.dictionary(db2, :atlas)
    assert Ref.get(ref, :fuel) == 450
  end
end
