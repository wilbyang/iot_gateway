defmodule IotGateway.Application do
  @moduledoc false

  use Application

  @port 4000

  @impl true
  def start(_type, _args) do
    # Attach telemetry handlers before any process starts
    IotGateway.Telemetry.attach()

    children = [
      # 1. Registry — must start first; connections register here after auth
      IotGateway.DeviceRegistry,

      # 2. ThousandIsland TCP server
      #    - num_acceptors: pool of OS-level accept() callers (default 100)
      #    - num_connections: hard cap; new connections are queued at TCP level
      #    - shutdown_timeout: millis to wait for in-flight connections on drain
      {ThousandIsland,
       port: @port,
       handler_module: IotGateway.Handler,
       num_acceptors: 100,
       num_connections: 16_384,
       shutdown_timeout: 15_000,
       handler_options: %{}}
    ]

    opts = [strategy: :one_for_one, name: IotGateway.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
