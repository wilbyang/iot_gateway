defmodule IotGateway.AlertEngine do
  @moduledoc """
  Evaluates sensor readings against threshold rules and fires alerts.

  Rules are loaded from application config (easily extended to ETS/DB).
  When a reading breaches a threshold, an alert is broadcast to ALL
  connected devices via DeviceRegistry.

  This is intentionally simple — a production system would use a time-series
  store, hysteresis windows, and per-device rule overrides. The point here
  is to demonstrate the pub/sub fan-out pattern.

  Config example (config/config.exs):
    config :iot_gateway, :alert_rules, [
      %{sensor: "temp",     warn: 30.0, crit: 40.0},
      %{sensor: "humidity", warn: 80.0, crit: 95.0}
    ]
  """

  alias IotGateway.DeviceRegistry

  @default_rules [
    %{sensor: "temp",     warn: 30.0, crit: 40.0},
    %{sensor: "humidity", warn: 80.0, crit: 95.0}
  ]

  @doc "Evaluate one reading and broadcast an alert if needed."
  @spec evaluate(device_id :: String.t(), sensor :: String.t(), value :: number()) :: :ok
  def evaluate(device_id, sensor, value) do
    rules = Application.get_env(:iot_gateway, :alert_rules, @default_rules)

    case Enum.find(rules, &(&1.sensor == sensor)) do
      nil -> :ok
      rule -> maybe_alert(device_id, sensor, value, rule)
    end
  end

  defp maybe_alert(device_id, sensor, value, rule) do
    cond do
      value >= rule.crit ->
        DeviceRegistry.broadcast_alert(%{
          "type"    => "alert",
          "level"   => "crit",
          "sensor"  => sensor,
          "value"   => value,
          "source"  => device_id,
          "message" => "CRITICAL: #{sensor}=#{value} from #{device_id}"
        })

      value >= rule.warn ->
        DeviceRegistry.broadcast_alert(%{
          "type"    => "alert",
          "level"   => "warn",
          "sensor"  => sensor,
          "value"   => value,
          "source"  => device_id,
          "message" => "WARNING: #{sensor}=#{value} from #{device_id}"
        })

      true ->
        :ok
    end
  end
end
