defmodule IotGateway.Server do
  @moduledoc """
  Stage 2 — Concurrent: spawn an unlinked process per connection.

  The acceptor loop now only accepts and immediately hands off — it never
  blocks on a single device. Thousands of devices can be connected at once.

  What's still missing:
  - No supervision: a crashed handler silently disappears.
  - No connection limit: a flood of connections exhausts memory.
  - No shared state: can't broadcast alerts to all connected devices.

  Protocol (this stage): newline-delimited plain text.
    → "reading temp 23.4\n"
    ← "ACK reading temp 23.4\n"
  """

  require Logger

  @port 4000

  def start do
    {:ok, listen_socket} =
      :gen_tcp.listen(@port, [
        :binary,
        packet: :line,
        active: false,
        reuseaddr: true
      ])

    Logger.info("[concurrent] listening on port #{@port}")
    accept_loop(listen_socket)
  end

  # ── acceptor: only accepts and spawns ────────────────────────────────────

  defp accept_loop(listen_socket) do
    {:ok, client} = :gen_tcp.accept(listen_socket)

    # Spawn handler, then transfer socket ownership so the new process
    # receives TCP messages and errors, not the acceptor.
    pid = spawn(fn -> serve(client) end)
    :gen_tcp.controlling_process(client, pid)

    Logger.info("[concurrent] device connected → handler #{inspect(pid)}")
    accept_loop(listen_socket)
  end

  # ── per-connection handler ────────────────────────────────────────────────

  defp serve(socket) do
    case :gen_tcp.recv(socket, 0) do
      {:ok, line} ->
        line = String.trim(line)
        Logger.info("[#{inspect(self())}] recv: #{line}")
        :gen_tcp.send(socket, "ACK #{line}\n")
        serve(socket)

      {:error, :closed} ->
        Logger.info("[#{inspect(self())}] disconnected")

      {:error, reason} ->
        Logger.warning("[#{inspect(self())}] error: #{inspect(reason)}")
    end
  end
end
