defmodule IotGateway.Handler do
  @moduledoc """
  ThousandIsland connection handler — replaces the hand-rolled Server +
  ConnectionSupervisor from earlier stages.

  ThousandIsland manages:
  - An acceptor pool (configurable num_acceptors, default 100)
  - A DynamicSupervisor for connection processes
  - Graceful drain on shutdown: waits for in-flight connections to finish
  - Backpressure: num_connections cap (configurable)

  This module only needs to implement the per-connection logic. The TCP
  machinery is entirely delegated.

  FSM state is carried in the `state` field returned from each callback.
  """

  use ThousandIsland.Handler
  require Logger

  alias IotGateway.{Protocol, DeviceRegistry, AlertEngine}

  @auth_timeout_ms 10_000

  @impl ThousandIsland.Handler
  def handle_connection(socket, _initial_state) do
    # Switch to 4-byte length-prefixed framing
    ThousandIsland.Socket.setopts(socket, packet: 4)

    :telemetry.execute([:iot_gateway, :connection, :start], %{count: 1}, %{})

    auth_timer = Process.send_after(self(), :auth_timeout, @auth_timeout_ms)
    {:continue, %{state: :waiting_auth, device_id: nil, auth_timer: auth_timer}}
  end

  @impl ThousandIsland.Handler
  def handle_close(_socket, server_state) do
    :telemetry.execute([:iot_gateway, :connection, :stop], %{count: 1}, %{})
    Logger.info("[handler] #{server_state.device_id || "unauthenticated"} disconnected")
    :ok
  end

  @impl ThousandIsland.Handler
  def handle_error(reason, _socket, server_state) do
    Logger.warning("[handler] #{server_state.device_id || "?"} error: #{inspect(reason)}")
    :ok
  end

  # ── inbound Erlang messages (auth timeout, broadcasts) ───────────────────
  # ThousandIsland state is {socket, user_state}; use GenServer handle_info/2

  @impl GenServer
  def handle_info(:auth_timeout, {socket, %{state: :waiting_auth} = s}) do
    Logger.warning("[handler] auth timeout")
    ThousandIsland.Socket.send(socket, Protocol.encode(%{"type" => "auth_error", "reason" => "timeout"}))
    {:stop, :normal, {socket, s}}
  end

  def handle_info(:auth_timeout, state), do: {:noreply, state, :timer.seconds(60)}

  def handle_info({:broadcast, alert}, {socket, %{state: :connected} = s}) do
    ThousandIsland.Socket.send(socket, Protocol.encode(alert))
    {:noreply, {socket, s}, :timer.seconds(60)}
  end

  def handle_info({:broadcast, _alert}, state), do: {:noreply, state, :timer.seconds(60)}

  # ── FSM dispatch ─────────────────────────────────────────────────────────

  defp dispatch(%{"type" => "auth", "device_id" => id, "token" => tok},
                %{state: :waiting_auth} = s) do
    if Protocol.valid_token?(id, tok) do
      Process.cancel_timer(s.auth_timer)
      Registry.register(DeviceRegistry, id, :handler)
      Logger.info("[handler] auth OK — #{id}")
      :telemetry.execute([:iot_gateway, :device, :authenticated], %{count: 1}, %{device_id: id})
      # Can't easily send here — return :continue with a flag to send auth_ok
      # ThousandIsland doesn't pass socket into dispatch, so we use a message trick:
      # Instead, return the socket via a wrapper below.
      {:auth_ok, %{s | state: :connected, device_id: id}}
    else
      Logger.warning("[handler] auth FAIL — #{id}")
      {:auth_fail, s}
    end
  end

  defp dispatch(%{"type" => "ping"}, %{state: :connected} = s),
    do: {:pong, s}

  defp dispatch(%{"type" => "reading", "sensor" => sensor, "value" => value, "ts" => ts},
                %{state: :connected} = s) do
    Logger.info("[device #{s.device_id}] #{sensor}=#{value} @#{ts}")
    :telemetry.execute(
      [:iot_gateway, :reading, :received],
      %{value: value},
      %{device_id: s.device_id, sensor: sensor}
    )
    AlertEngine.evaluate(s.device_id, sensor, value)
    {:ack, sensor, s}
  end

  defp dispatch(msg, %{state: :waiting_auth} = s) do
    Logger.warning("[handler] unauthed msg: #{inspect(msg)}")
    {:unauthed, s}
  end

  defp dispatch(msg, s) do
    Logger.debug("[handler] unknown: #{inspect(msg)}")
    {:continue, s}
  end

  # ThousandIsland.Handler requires handle_data to return {:continue | :close, state}.
  # We do the reply inside handle_data by matching the tagged tuples from dispatch.
  # Override handle_data to thread socket through:
  @impl ThousandIsland.Handler
  def handle_data(payload, socket, server_state) do
    case Protocol.decode(payload) do
      {:ok, msg} ->
        case dispatch(msg, server_state) do
          {:auth_ok, new_state} ->
            ThousandIsland.Socket.send(socket, Protocol.encode(%{"type" => "auth_ok", "device_id" => new_state.device_id}))
            {:continue, new_state}

          {:auth_fail, new_state} ->
            ThousandIsland.Socket.send(socket, Protocol.encode(%{"type" => "auth_error", "reason" => "invalid_token"}))
            {:close, new_state}

          {:unauthed, new_state} ->
            ThousandIsland.Socket.send(socket, Protocol.encode(%{"type" => "auth_error", "reason" => "not_authenticated"}))
            {:close, new_state}

          {:pong, new_state} ->
            ThousandIsland.Socket.send(socket, Protocol.encode(%{"type" => "pong"}))
            {:continue, new_state}

          {:ack, sensor, new_state} ->
            ThousandIsland.Socket.send(socket, Protocol.encode(%{"type" => "ack", "sensor" => sensor}))
            {:continue, new_state}

          {:continue, new_state} ->
            {:continue, new_state}
        end

      {:error, reason} ->
        Logger.warning("[handler #{inspect(self())}] bad frame: #{inspect(reason)}")
        {:continue, server_state}
    end
  end
end
