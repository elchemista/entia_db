defmodule EntiaDB.EalDoctorTest do
  use ExUnit.Case, async: false
  import ExUnit.CaptureIO

  alias Mix.Tasks.Entia.Doctor

  @moduletag :tmp_dir

  test "checks multiple files and reports the first error from each failed file", %{tmp_dir: dir} do
    a = Path.join(dir, "one.eal")
    b = Path.join(dir, "two.eal")
    File.write!(a, "CREATE task(1)")
    File.write!(b, "GET task\n  PAGE 0")
    assert capture_io(fn -> Doctor.run(["--eal", a, b, "--syntax-only"]) end) =~ "2 input"

    File.write!(a, "-- header\r\n\tGET task WHER x = 2")
    e = assert_raise Mix.Error, fn -> Doctor.run(["--eal", a, "--eal", b]) end
    assert e.message =~ "one.eal:2:11: parse syntax_error"
    assert e.message =~ "did you mean `WHERE`"
    assert e.message =~ "\tGET task WHER x = 2\n\t         ^"
    assert e.message =~ "two.eal:2:3: validate type_error"
    assert e.message =~ "  PAGE 0\n  ^"
    assert Enum.sort(File.ls!(dir)) == ["one.eal", "two.eal"]
  end

  test "reads standard input and marks a missing closing token at EOF" do
    assert capture_io("GET task WHERE done = $done", fn -> Doctor.run(["--eal", "-"]) end) =~
             "static checks passed"

    assert_raise Mix.Error, ~r/<stdin>:3:1:.*END.*\n\n\^/s, fn ->
      capture_io("ATOMIC\n RETURN 1\n", fn -> Doctor.run(["--eal", "-"]) end)
    end
  end

  test "standard input preserves UTF-8 bytes and restores the original encoding" do
    assert capture_io("RETURN \"è界\"", fn ->
             before = :io.getopts(:standard_io)
             Doctor.run(["--eal", "-"])
             assert :io.getopts(:standard_io) == before
           end) =~ "static checks passed"

    assert_raise Mix.Error, ~r/<stdin>.*UTF-8/, fn ->
      capture_io(<<"RETURN \"", 255, "\"">>, fn -> Doctor.run(["--eal", "-"]) end)
    end

    assert_raise Mix.Error, ~r/limit_exceeded/, fn ->
      capture_io("RETURN 1" <> String.duplicate(" ", 70_000), fn -> Doctor.run(["--eal", "-"]) end)
    end
  end

  test "file errors and mixed migration options cannot pass", %{tmp_dir: dir} do
    file = Path.join(dir, "query.eal")
    assert_raise Mix.Error, ~r/query.eal.*no such file/, fn -> Doctor.run(["--eal", file]) end
    File.write!(file, <<255>>)
    assert_raise Mix.Error, ~r/query.eal.*UTF-8/, fn -> Doctor.run(["--eal", file]) end

    for opt <- ["--file", "--dir", "--backup"] do
      assert_raise Mix.Error, ~r/Usage/, fn -> Doctor.run(["--eal", file, opt, dir]) end
    end

    assert_raise Mix.Error, ~r/Usage/, fn -> Doctor.run(["--syntax-only"]) end
  end
end
