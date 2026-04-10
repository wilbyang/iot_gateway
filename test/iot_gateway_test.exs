defmodule IotGatewayTest do
  use ExUnit.Case
  doctest IotGateway

  test "greets the world" do
    assert IotGateway.hello() == :world
  end
end
