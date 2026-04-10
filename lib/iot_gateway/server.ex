defmodule IotGateway.Server do
  @moduledoc """
  Stage 1 — Naive single-process TCP server.

  Accepts ONE client at a time. The acceptor and the connection handler
  are the same process, so the second device must wait in the OS backlog
  until the first one disconnects.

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
        packet: :line,    # kernel splits stream at \n for us
        active: false,    # we drive recv/2 explicitly — simplest mental model
        reuseaddr: true
      ])

    Logger.info("[naive] listening on port #{@port}")
    accept_loop(listen_socket)
  end

  # ── single accept → handle → loop ────────────────────────────────────────

  defp accept_loop(listen_socket) do
    {:ok, client} = :gen_tcp.accept(listen_socket)
    Logger.info("[naive] device connected")
    serve(client)
    accept_loop(listen_socket)
  end

  defp serve(socket) do
    case :gen_tcp.recv(socket, 0) do
      {:ok, line} ->
        line = String.trim(line)
        Logger.info("[naive] recv: #{line}")
        :gen_tcp.send(socket, "ACK #{line}\n")
        serve(socket)

      {:error, :closed} ->
        Logger.info("[naive] device disconnected")

      {:error, reason} ->
        Logger.warning("[naive] error: #{inspect(reason)}")
    end
  end
end
