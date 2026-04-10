defmodule IotGateway.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    # Stage 1: kick off the blocking server in a plain Task so the
    # application supervisor itself can still start.
    children = [
      {Task, fn -> IotGateway.Server.start() end}
    ]

    opts = [strategy: :one_for_one, name: IotGateway.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
