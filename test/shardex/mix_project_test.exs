defmodule Shardex.MixProjectTest do
  use ExUnit.Case, async: true

  test "Hex dependency resolution uses a 7-day cooldown" do
    assert Mix.Project.config()[:hex][:cooldown] == "7d"
  end
end
