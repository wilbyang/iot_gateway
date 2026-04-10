defmodule IotGateway.Telemetry do
  @moduledoc """
  Telemetry event definitions and a lightweight console reporter.

  Events emitted:
    [:iot_gateway, :connection, :start]      — new TCP connection accepted
    [:iot_gateway, :connection, :stop]       — connection closed (any reason)
    [:iot_gateway, :device, :authenticated]  — device passed auth
    [:iot_gateway, :reading, :received]      — sensor reading ingested
      measurements: %{value: float}
      metadata:     %{device_id: string, sensor: string}

  In production wire these to Prometheus via PromEx or to StatsD via
  :telemetry_metrics_statsd. Here we attach a simple console handler so
  the events are visible during development.
  """

  require Logger

  @events [
    [:iot_gateway, :connection, :start],
    [:iot_gateway, :connection, :stop],
    [:iot_gateway, :device, :authenticated],
    [:iot_gateway, :reading, :received]
  ]

  def attach do
    :telemetry.attach_many(
      "iot-gateway-logger",
      @events,
      &__MODULE__.handle_event/4,
      nil
    )
  end

  def handle_event([:iot_gateway, :connection, :start], _meas, _meta, _cfg) do
    Logger.debug("[telemetry] connection:start")
  end

  def handle_event([:iot_gateway, :connection, :stop], _meas, _meta, _cfg) do
    Logger.debug("[telemetry] connection:stop")
  end

  def handle_event([:iot_gateway, :device, :authenticated], _meas, %{device_id: id}, _cfg) do
    Logger.info("[telemetry] device authenticated: #{id}")
  end

  def handle_event([:iot_gateway, :reading, :received], %{value: v},
                   %{device_id: id, sensor: s}, _cfg) do
    Logger.debug("[telemetry] reading #{id}/#{s}=#{v}")
  end
end
