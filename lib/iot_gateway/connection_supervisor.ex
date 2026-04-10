defmodule IotGateway.ConnectionSupervisor do
  @moduledoc """
  DynamicSupervisor for per-connection GenServers.

  Using DynamicSupervisor instead of a plain Supervisor because the number
  of children is not known at compile time — devices connect and disconnect
  at runtime. Each child is started with restart: :temporary so a device
  disconnect (normal exit) doesn't trigger a restart.
  """

  use DynamicSupervisor

  def start_link(init_arg) do
    DynamicSupervisor.start_link(__MODULE__, init_arg, name: __MODULE__)
  end

  @impl true
  def init(_init_arg) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end

  @doc "Spin up a supervised Connection for an accepted socket."
  def start_connection(socket) do
    DynamicSupervisor.start_child(__MODULE__, {IotGateway.Connection, socket})
  end
end
