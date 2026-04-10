defmodule IotGateway.Connection do
  @moduledoc """
  Per-connection GenServer.

  Owns one TCP socket for its lifetime. Runs in active: :once mode —
  the socket delivers exactly one TCP message as an Erlang message, then
  goes quiet until we re-arm it. This lets the process mailbox act as a
  natural backpressure buffer: the device can't flood us faster than we
  can schedule.

  Supervised by IotGateway.ConnectionSupervisor, so crashes are logged
  and the socket is cleaned up automatically.
  """

  use GenServer, restart: :temporary  # don't restart on device disconnect
  require Logger

  # ── public API ───────────────────────────────────────────────────────────

  def start_link(socket) do
    GenServer.start_link(__MODULE__, socket)
  end

  # ── GenServer callbacks ──────────────────────────────────────────────────

  @impl true
  def init(socket) do
    # Switch to active: :once — deliver the FIRST packet as a message,
    # then pause. We re-arm after each message in handle_info.
    :inet.setopts(socket, active: :once)
    {:ok, %{socket: socket}}
  end

  # Incoming TCP data (line, because listen_socket was opened with packet: :line)
  @impl true
  def handle_info({:tcp, socket, line}, %{socket: socket} = state) do
    line = String.trim(line)
    Logger.info("[conn #{inspect(self())}] recv: #{line}")
    :gen_tcp.send(socket, "ACK #{line}\n")
    # Re-arm: receive exactly one more message, then pause again.
    :inet.setopts(socket, active: :once)
    {:noreply, state}
  end

  # Socket closed by device
  def handle_info({:tcp_closed, _socket}, state) do
    Logger.info("[conn #{inspect(self())}] device disconnected")
    {:stop, :normal, state}
  end

  # Socket error
  def handle_info({:tcp_error, _socket, reason}, state) do
    Logger.warning("[conn #{inspect(self())}] error: #{inspect(reason)}")
    {:stop, reason, state}
  end

  @impl true
  def terminate(_reason, %{socket: socket}) do
    :gen_tcp.close(socket)
  end
end
