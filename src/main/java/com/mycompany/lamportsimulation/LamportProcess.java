/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package com.mycompany.lamportsimulation;

/**
 *
 * @author amel
 */
import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class LamportProcess {
    // Message types
    enum Type { REQUEST, REPLY, RELEASE }

    static class Message {
        Type type;
        long timestamp;
        int sender;

        Message(Type t, long ts, int s) { type = t; timestamp = ts; sender = s; }

        static Message fromLine(String line) {
            // "MSG|TYPE|timestamp|sender"
            String[] parts = line.split("\\|");
            if (parts.length < 4) return null;
            Type t = Type.valueOf(parts[1]);
            long ts = Long.parseLong(parts[2]);
            int s = Integer.parseInt(parts[3]);
            return new Message(t, ts, s);
        }

        String toLine() {
            return String.format("MSG|%s|%d|%d", type.name(), timestamp, sender);
        }
    }

    // For queue ordering (timestamp, pid)
    static class Req implements Comparable<Req> {
        final long ts;
        final int pid;
        Req(long ts, int pid) { this.ts = ts; this.pid = pid; }
        public int compareTo(Req o) {
            int c = Long.compare(this.ts, o.ts);
            if (c != 0) return c;
            return Integer.compare(this.pid, o.pid);
        }
        public boolean equals(Object o) {
            if (!(o instanceof Req)) return false;
            Req r = (Req)o;
            return this.ts == r.ts && this.pid == r.pid;
        }
        public int hashCode() { return Objects.hash(ts, pid); }
        public String toString() { return "(" + ts + "," + pid + ")"; }
    }

    private final int myPid;
    private final Map<Integer, InetSocketAddress> config; // pid -> (host,port)
    private final int N;

    // Networking
    private ServerSocket serverSocket;
    private final Map<Integer, Socket> sockets = new ConcurrentHashMap<>();
    private final Map<Integer, PrintWriter> writers = new ConcurrentHashMap<>();
    private final ExecutorService connPool = Executors.newCachedThreadPool();

    // Lamport algorithm state
    private final Object lock = new Object();
    private long Hi = 0; // local lamport clock
    private final PriorityQueue<Req> FAi = new PriorityQueue<>();
    private final Set<Integer> Ati = new HashSet<>(); // waiting replies set
    private Req myRequest = null;

    // For waiting thread notification
    private final Object csWait = new Object();

    // For graceful shutdown
    private volatile boolean running = true;

    public LamportProcess(int myPid, Map<Integer, InetSocketAddress> config) {
        this.myPid = myPid;
        this.config = config;
        this.N = config.size();
    }

    // increment and return local clock
    private long tick() {
        synchronized (lock) {
            Hi++;
            return Hi;
        }
    }

    // receive update
    private void updateOnReceive(long rts) {
        synchronized (lock) {
            Hi = Math.max(Hi, rts) + 1;
        }
    }

    // Add request to local queue
    private void addRequest(Req r) {
        synchronized (lock) {
            // Avoid duplicates
            boolean present = FAi.stream().anyMatch(rr -> rr.pid == r.pid && rr.ts == r.ts);
            if (!present) FAi.add(r);
        }
    }

    // Remove a request by pid
    private void removeRequestByPid(int pid) {
        synchronized (lock) {
            FAi.removeIf(rr -> rr.pid == pid);
        }
    }

    // Check if own request is head
    private boolean isMyRequestHead() {
        synchronized (lock) {
            if (myRequest == null) return false;
            Req head = FAi.peek();
            return head != null && head.equals(myRequest);
        }
    }

    // Send a message to one destination (thread-safe)
    private void sendMessageTo(int destPid, Message msg) {
        PrintWriter out = writers.get(destPid);
        if (out == null) {
            System.err.println("No writer for pid " + destPid + " yet.");
            return;
        }
        out.println(msg.toLine());
        out.flush();
        // System.out.printf("[P%d] Sent %s -> P%d\n", myPid, msg.toLine(), destPid);
    }

    // Multicast to all others
    private void multicast(Message msg) {
        for (int pid : config.keySet()) {
            if (pid == myPid) continue;
            sendMessageTo(pid, msg);
        }
    }

    // Request critical section
    public void requestCS() {
        long ts;
        synchronized (lock) {
            ts = tick();
            myRequest = new Req(ts, myPid);
            FAi.add(myRequest);
            // Ati = all other processes
            Ati.clear();
            for (int pid : config.keySet()) if (pid != myPid) Ati.add(pid);
        }
        Message reqMsg = new Message(Type.REQUEST, ts, myPid);
        multicast(reqMsg);
        System.out.printf("[P%d] REQUEST sent ts=%d. FAi=%s Ati=%s\n", myPid, ts, snapshotFAi(), snapshotAti());

        // Wait until Ati empty AND myRequest is head
        synchronized (csWait) {
            while (running) {
                boolean canEnter;
                synchronized (lock) {
                    canEnter = Ati.isEmpty() && isMyRequestHead();
                }
                if (canEnter) break;
                try { csWait.wait(200); } catch (InterruptedException ignored) {}
            }
        }

        enterCS();

        // upon exit, call release
        releaseCS();
    }

    private void enterCS() {
        long current;
        synchronized (lock) { current = Hi; }
        System.out.printf("*** [P%d] ENTER CS (Hi=%d) ***\n", myPid, current);
        try { Thread.sleep(250 + new Random().nextInt(300)); } catch (InterruptedException ignored) {}
        System.out.printf("*** [P%d] EXIT  CS (Hi=%d) ***\n", myPid, current);
    }

    // Release CS
    private void releaseCS() {
        long ts;
        synchronized (lock) {
            ts = tick();
            // remove own request from FAi
            removeRequestByPid(myPid);
            myRequest = null;
        }
        Message rel = new Message(Type.RELEASE, ts, myPid);
        multicast(rel);
        System.out.printf("[P%d] RELEASE sent ts=%d. FAi=%s\n", myPid, ts, snapshotFAi());
    }

    // Helpers for printing snapshots
    private String snapshotFAi() {
        synchronized (lock) {
            return FAi.toString();
        }
    }
    private String snapshotAti() {
        synchronized (lock) {
            return Ati.toString();
        }
    }

    // Handle incoming message line
    private void handleIncoming(String line) {
        if (line == null) return;
        if (line.startsWith("HELLO|")) {
            // ignore or used during handshake
            return;
        }
        if (!line.startsWith("MSG|")) return;
        Message m = Message.fromLine(line);
        if (m == null) return;

        // Lamport update: Hi = max(Hi, Hj) + 1
        updateOnReceive(m.timestamp);

        switch (m.type) {
            case REQUEST:
                // add request to FAi
                addRequest(new Req(m.timestamp, m.sender));
                long tsReply;
                synchronized (lock) { tsReply = tick(); }
                Message rep = new Message(Type.REPLY, tsReply, myPid);
                sendMessageTo(m.sender, rep);
                System.out.printf("[P%d] RECV REQUEST from P%d (ts=%d). Sent REPLY (Hi=%d). FAi=%s\n",
                        myPid, m.sender, m.timestamp, Hi, snapshotFAi());
                break;

            case REPLY:
                boolean removed = false;
                synchronized (lock) {
                    removed = Ati.remove(m.sender);
                }
                System.out.printf("[P%d] RECV REPLY from P%d (ts=%d). Ati=%s\n",
                        myPid, m.sender, m.timestamp, snapshotAti());
                synchronized (csWait) { csWait.notifyAll(); }
                break;

            case RELEASE:
                removeRequestByPid(m.sender);
                System.out.printf("[P%d] RECV RELEASE from P%d (ts=%d). FAi=%s\n",
                        myPid, m.sender, m.timestamp, snapshotFAi());
                synchronized (csWait) { csWait.notifyAll(); }
                break;
        }
    }

    // ---------------- Networking code ----------------

    // Start server to accept inbound connections
    private void startServer(int port) throws IOException {
        serverSocket = new ServerSocket(port);
        System.out.printf("[P%d] Server listening on port %d\n", myPid, port);
        connPool.submit(() -> {
            while (running) {
                try {
                    Socket s = serverSocket.accept();
                    connPool.submit(() -> handleSocket(s));
                } catch (IOException e) {
                    if (!running) break;
                    System.err.println("[P" + myPid + "] Server accept error: " + e.getMessage());
                }
            }
        });
    }

    // Handle a newly accepted inbound socket
    private void handleSocket(Socket s) {
        try {
            BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
            PrintWriter out = new PrintWriter(new OutputStreamWriter(s.getOutputStream()), true);
            String hello = in.readLine();
            if (hello != null && hello.startsWith("HELLO|")) {
                int remotePid = Integer.parseInt(hello.split("\\|")[1]);
                out.println("HELLO|" + myPid);
                out.flush();
                sockets.put(remotePid, s);
                writers.put(remotePid, out);
                System.out.printf("[P%d] Accepted connection from P%d\n", myPid, remotePid);
                String line;
                while ((line = in.readLine()) != null) {
                    handleIncoming(line);
                }
                System.out.printf("[P%d] Connection closed by P%d\n", myPid, remotePid);
                writers.remove(remotePid);
                sockets.remove(remotePid);
                try { s.close(); } catch (IOException ignored) {}
            } else {
                // no handshake, close
                try { s.close(); } catch (IOException ignored) {}
            }
        } catch (IOException e) {
            // ignore or log
        }
    }

    // Connect to remote peer (client side)
    private void connectToPeer(int destPid, InetSocketAddress addr) {
        // Avoid connecting to self
        if (destPid == myPid) return;
        while (running && !writers.containsKey(destPid)) {
            try {
                Socket sock = new Socket();
                sock.connect(addr, 3000);
                PrintWriter out = new PrintWriter(new OutputStreamWriter(sock.getOutputStream()), true);
                BufferedReader in = new BufferedReader(new InputStreamReader(sock.getInputStream()));
                // send HELLO
                out.println("HELLO|" + myPid);
                out.flush();
                // expect HELLO back
                String hello = in.readLine();
                if (hello != null && hello.startsWith("HELLO|")) {
                    int remotePid = Integer.parseInt(hello.split("\\|")[1]);
                    if (remotePid != destPid) {
                        // unexpected, but accept remotePid as the id
                        System.err.printf("[P%d] Warning: expected HELLO from %d but got %d\n", myPid, destPid, remotePid);
                    }
                    sockets.put(remotePid, sock);
                    writers.put(remotePid, out);
                    System.out.printf("[P%d] Connected to P%d at %s:%d\n", myPid, remotePid, addr.getHostString(), addr.getPort());
                    // start reader loop for this client socket
                    connPool.submit(() -> {
                        try {
                            String line;
                            while ((line = in.readLine()) != null) {
                                handleIncoming(line);
                            }
                        } catch (IOException e) {
                            // socket closed
                        } finally {
                            writers.remove(remotePid);
                            sockets.remove(remotePid);
                            try { sock.close(); } catch (IOException ignored) {}
                        }
                    });
                    break;
                } else {
                    out.close();
                    in.close();
                    sock.close();
                }
            } catch (IOException e) {
                // retry after delay
                try { Thread.sleep(500); } catch (InterruptedException ignored) {}
            }
        }
    }

    // Connect to all peers (client side). Run in background threads.
    private void connectToAllPeers() {
        for (Map.Entry<Integer, InetSocketAddress> e : config.entrySet()) {
            int dest = e.getKey();
            InetSocketAddress addr = e.getValue();
            if (dest == myPid) continue;
            connPool.submit(() -> connectToPeer(dest, addr));
        }
    }

    // Read config file
    private static Map<Integer, InetSocketAddress> readConfig(String file) throws IOException {
        Map<Integer, InetSocketAddress> map = new TreeMap<>();
        try (BufferedReader br = new BufferedReader(new FileReader(file))) {
            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty() || line.startsWith("#")) continue;
                String[] parts = line.split("\\s+");
                if (parts.length < 3) continue;
                int pid = Integer.parseInt(parts[0]);
                String host = parts[1];
                int port = Integer.parseInt(parts[2]);
                map.put(pid, new InetSocketAddress(host, port));
            }
        }
        return map;
    }

    // Start console input loop for manual requests
    private void consoleLoop() {
        connPool.submit(() -> {
            try (BufferedReader console = new BufferedReader(new InputStreamReader(System.in))) {
                String cmd;
                while (running && (cmd = console.readLine()) != null) {
                    cmd = cmd.trim();
                    if (cmd.equalsIgnoreCase("request")) {
                        // request CS in a new thread so console isn't blocked
                        connPool.submit(this::requestCS);
                    } else if (cmd.equalsIgnoreCase("exit")) {
                        shutdown();
                        break;
                    } else if (cmd.equalsIgnoreCase("status")) {
                        synchronized (lock) {
                            System.out.printf("[P%d] Hi=%d FAi=%s Ati=%s sockets=%d\n",
                                    myPid, Hi, FAi.toString(), Ati.toString(), writers.size());
                        }
                    } else {
                        System.out.println("Commands: request | status | exit");
                    }
                }
            } catch (IOException ignored) {}
        });
    }

    // Start the process (server + connect + console)
    public void start(int myPort) throws IOException {
        startServer(myPort);
        connectToAllPeers();
        // Wait briefly to let connections establish
        System.out.println("Type 'request' to request CS, 'status' to view state, 'exit' to stop.");
        consoleLoop();
    }

    // Shutdown
    public void shutdown() {
        running = false;
        try { if (serverSocket != null) serverSocket.close(); } catch (IOException ignored) {}
        connPool.shutdownNow();
        writers.values().forEach(PrintWriter::close);
        sockets.values().forEach(s -> { try { s.close(); } catch (IOException ignored) {} });
        System.out.printf("[P%d] Shutting down.\n", myPid);
    }

    // Main
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: java LamportProcess <myPid> <configFile>");
            System.exit(1);
        }
        int myPid = Integer.parseInt(args[0]);
        String cfg = args[1];
        Map<Integer, InetSocketAddress> map = readConfig(cfg);
        if (!map.containsKey(myPid)) {
            System.err.println("Config must contain an entry for myPid.");
            System.exit(1);
        }

        LamportProcess p = new LamportProcess(myPid, map);
        int myPort = map.get(myPid).getPort();
        p.start(myPort);

        // Add a small shutdown hook to ensure sockets close on ctrl-c
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            p.shutdown();
        }));
    }
}

