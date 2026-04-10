defmodule IotGateway.DeviceRegistry do
  @moduledoc """
  Tracks authenticated device connections using Elixir's built-in Registry.

  Each Connection registers itself under its device_id after successful auth.
  This enables:
  - Looking up whether a specific device is online
  - Broadcasting messages to all connected devices or a subset
  - The supervisor to observe which device pids are alive

  Registry is :unique per device_id — a second connection from the same
  device_id displaces the first (handled in Connection via via_tuple).
  """

  @registry __MODULE__

  def child_spec(_opts) do
    Registry.child_spec(keys: :unique, name: @registry)
  end

  @doc "Returns a via-tuple for use in GenServer.start_link/3."
  def via(device_id), do: {:via, Registry, {@registry, device_id}}

  @doc "Returns the pid for a device, or nil if not connected."
  def lookup(device_id) do
    case Registry.lookup(@registry, device_id) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  @doc "List all currently connected device_ids."
  def connected_devices do
    Registry.select(@registry, [{{:"$1", :_, :_}, [], [:"$1"]}])
  end

  @doc "Send an alert map to every connected device."
  def broadcast_alert(alert) when is_map(alert) do
    for device_id <- connected_devices() do
      case lookup(device_id) do
        nil -> :ok
        pid -> send(pid, {:broadcast, alert})
      end
    end
    :ok
  end
end
