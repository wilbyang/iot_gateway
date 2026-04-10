defmodule IotGateway.Server do
  @moduledoc """
  Stage 3 — OTP: supervised acceptor + DynamicSupervisor for connections.

  The acceptor runs as a long-lived GenServer (restart: :permanent).
  Each accepted socket becomes a supervised Connection (restart: :temporary).
  Crashes in one connection can't affect others; the supervisor tree restarts
  the acceptor if it ever dies unexpectedly.

  active: :once in Connection.init/1 replaces the manual recv loop: the
  socket delivers TCP messages directly to the process mailbox.

  Protocol (this stage): newline-delimited plain text.
    → "reading temp 23.4\n"
    ← "ACK reading temp 23.4\n"
  """

  use GenServer
  require Logger

  @port 4000

  # ── public API ───────────────────────────────────────────────────────────

  def start_link(_opts) do
    GenServer.start_link(__MODULE__, :ok, name: __MODULE__)
  end

  # ── GenServer callbacks ──────────────────────────────────────────────────

  @impl true
  def init(:ok) do
    {:ok, listen_socket} =
      :gen_tcp.listen(@port, [
        :binary,
        packet: :raw,    # Connection.init/1 sets packet: 4 after accept
        active: false,   # acceptor never reads data, only accepts
        reuseaddr: true
      ])

    Logger.info("[otp] listening on port #{@port}")
    # Trigger the first accept without blocking init/1
    send(self(), :accept)
    {:ok, %{listen_socket: listen_socket}}
  end

  # Non-blocking accept: handle_info returns immediately after spawning
  # a Connection, then sends :accept to itself again.
  @impl true
  def handle_info(:accept, %{listen_socket: ls} = state) do
    case :gen_tcp.accept(ls, 500) do
      {:ok, client} ->
        {:ok, pid} = IotGateway.ConnectionSupervisor.start_connection(client)
        # Transfer ownership: client socket now belongs to the Connection GenServer
        :gen_tcp.controlling_process(client, pid)
        Logger.info("[otp] accepted → #{inspect(pid)}")

      {:error, :timeout} ->
        :ok  # no client waiting, loop back

      {:error, reason} ->
        Logger.error("[otp] accept error: #{inspect(reason)}")
    end

    send(self(), :accept)
    {:noreply, state}
  end

  @impl true
  def terminate(_reason, %{listen_socket: ls}) do
    :gen_tcp.close(ls)
  end
end
