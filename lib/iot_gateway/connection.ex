defmodule IotGateway.Connection do
  @moduledoc """
  Per-connection GenServer with explicit authentication FSM.

  States:
    :waiting_auth  — socket just accepted; first message MUST be auth
    :connected     — device authenticated; readings accepted

  A device that sends any message other than auth while in :waiting_auth
  gets an auth_error response and the connection is closed. There is a
  configurable auth timeout: devices that never send auth are evicted.

  active: :once keeps backpressure: we arm the socket for exactly one
  inbound message at a time, process it, then re-arm.
  """

  use GenServer, restart: :temporary
  require Logger

  alias IotGateway.{Protocol, DeviceRegistry, AlertEngine}

  @auth_timeout_ms 10_000  # evict unauthenticated devices after 10 s

  # ── public API ───────────────────────────────────────────────────────────

  def start_link(socket) do
    GenServer.start_link(__MODULE__, socket)
  end

  # ── GenServer callbacks ──────────────────────────────────────────────────

  @impl true
  def init(socket) do
    # packet: 4 → kernel reads the 4-byte header and delivers only the payload
    :inet.setopts(socket, packet: 4, active: :once)

    auth_timer = Process.send_after(self(), :auth_timeout, @auth_timeout_ms)
    {:ok, %{socket: socket, state: :waiting_auth, device_id: nil, auth_timer: auth_timer}}
  end

  # ── handle_info — all clauses grouped ────────────────────────────────────

  @impl true
  # Inbound TCP data
  def handle_info({:tcp, socket, payload}, %{socket: socket} = s) do
    s =
      case Protocol.decode(payload) do
        {:ok, msg} -> handle_message(msg, s)
        {:error, reason} ->
          Logger.warning("[conn #{inspect(self())}] bad frame: #{inspect(reason)}")
          s
      end

    if s.state != :closed do
      :inet.setopts(socket, active: :once)
    end

    {:noreply, s}
  end

  # Socket closed by device
  def handle_info({:tcp_closed, _}, s) do
    Logger.info("[conn #{inspect(self())}] #{s.device_id || "unauthenticated"} closed")
    {:stop, :normal, s}
  end

  # Socket error
  def handle_info({:tcp_error, _, reason}, s) do
    Logger.warning("[conn #{inspect(self())}] tcp error: #{inspect(reason)}")
    {:stop, reason, s}
  end

  # Auth deadline expired while still unauthenticated
  def handle_info(:auth_timeout, %{state: :waiting_auth} = s) do
    Logger.warning("[conn #{inspect(self())}] auth timeout, closing")
    send_msg(s.socket, %{"type" => "auth_error", "reason" => "timeout"})
    {:stop, :normal, s}
  end

  # Auth timeout fired but device already authenticated — ignore
  def handle_info(:auth_timeout, s), do: {:noreply, s}

  # Alert broadcast from AlertEngine
  def handle_info({:broadcast, alert}, %{state: :connected} = s) do
    send_msg(s.socket, alert)
    {:noreply, s}
  end

  def handle_info({:broadcast, _alert}, s), do: {:noreply, s}

  # ── handle_message — FSM dispatch (all clauses grouped) ──────────────────

  defp handle_message(%{"type" => "auth", "device_id" => id, "token" => tok},
                      %{state: :waiting_auth} = s) do
    if Protocol.valid_token?(id, tok) do
      Process.cancel_timer(s.auth_timer)
      # Register in the global device registry so we can receive broadcasts
      Registry.register(DeviceRegistry, id, :connection)
      Logger.info("[conn #{inspect(self())}] auth OK — device #{id}")
      send_msg(s.socket, %{"type" => "auth_ok", "device_id" => id})
      %{s | state: :connected, device_id: id}
    else
      Logger.warning("[conn #{inspect(self())}] auth FAIL — device #{id}")
      send_msg(s.socket, %{"type" => "auth_error", "reason" => "invalid_token"})
      %{s | state: :closed}
    end
  end

  defp handle_message(%{"type" => "ping"}, %{state: :connected} = s) do
    send_msg(s.socket, %{"type" => "pong"})
    s
  end

  defp handle_message(%{"type" => "reading", "sensor" => sensor,
                         "value" => value, "ts" => ts},
                      %{state: :connected} = s) do
    Logger.info("[device #{s.device_id}] #{sensor}=#{value} @#{ts}")
    send_msg(s.socket, %{"type" => "ack", "sensor" => sensor})
    # Evaluate thresholds; may broadcast alert to all connected devices
    AlertEngine.evaluate(s.device_id, sensor, value)
    s
  end

  # Any message while not authed → reject and close
  defp handle_message(msg, %{state: :waiting_auth} = s) do
    Logger.warning("[conn #{inspect(self())}] unauthed message: #{inspect(msg)}")
    send_msg(s.socket, %{"type" => "auth_error", "reason" => "not_authenticated"})
    %{s | state: :closed}
  end

  defp handle_message(msg, s) do
    Logger.debug("[device #{s.device_id}] unknown message: #{inspect(msg)}")
    s
  end

  # ── helpers ──────────────────────────────────────────────────────────────

  defp send_msg(socket, msg) do
    :gen_tcp.send(socket, Protocol.encode(msg))
  end

  @impl true
  def terminate(_reason, %{socket: socket}) do
    :gen_tcp.close(socket)
  end
end
