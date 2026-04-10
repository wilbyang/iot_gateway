defmodule IotGateway.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      IotGateway.DeviceRegistry,       # Registry — must be first
      IotGateway.ConnectionSupervisor, # DynamicSupervisor for connections
      IotGateway.Server                # TCP acceptor GenServer
    ]

    opts = [strategy: :one_for_one, name: IotGateway.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
