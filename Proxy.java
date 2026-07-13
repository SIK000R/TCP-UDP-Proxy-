import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class Proxy {

    public String proxyId;
    public int proxyPort = 0;
    public Set<ServerInformation> collectedServers = new HashSet<>();
    public Map<String, ServerInformation> serversKeyMap = new ConcurrentHashMap<>();
    public Map<String, ServerInformation> proxyMap = new ConcurrentHashMap<>();
    public Map<String, String> keysViaProxy = new ConcurrentHashMap<>();

    public static void main(String[] args) {

        Proxy proxy = new Proxy();
        proxy.parseArgs(args);
        proxy.firstConnection();
        proxy.showKeysAndServers();
        proxy.reconnectingServers();
        proxy.startListening();


    }

    //============================ Metody =============================

    //============ metoda do dzielenia informacji i zapisywania wstępnych informacji o serwerach ==========
    public void parseArgs(String[] args) {
        for (int i = 0; i < args.length;) {
            switch (args[i]) {
                case "-port":
                    try {
                        proxyPort = Integer.parseInt(args[i + 1]);
                    }catch (NumberFormatException e) {
                        System.err.println("Invalid port number: " + args[i + 1]);
                        System.exit(1);
                    }
                    i += 2;
                    break;
                case "-server":
                    if (i + 2 >= args.length) {
                        System.err.println("Missing address or port after -server");
                        System.exit(1);
                    }
                    try{
                        InetAddress serverAddress = InetAddress.getByName(args[i + 1]);
                        int serverPort = Integer.parseInt(args[i + 2]);
                        ServerInformation newServer = new ServerInformation(serverAddress, serverPort, Protocol.UNKNOWN, false);
                        collectedServers.add(newServer);
                    }catch (Exception e) {
                        System.err.println("Invalid address or port number: " + args[i + 1]);
                        System.exit(1);
                    }
                    i += 3;
                    break;
                default:
                    System.err.println("Unknown argument: " + args[i]);
                    System.exit(1);
            }
        }
        if(proxyPort == 0) {
            System.err.println("Proxy port must be specified");
            System.exit(1);
        }
        if(collectedServers.isEmpty()) {
            System.err.println("No servers were collected");
            System.exit(1);
        }
        try{
            String hostname = InetAddress.getLocalHost().getHostName();
            proxyId = hostname + ":" + proxyPort;
        }catch (Exception e) {
            System.err.println("Unable to create proxy ID: " + e.getMessage());
            System.exit(1);
        }

    }
    //===================== metoda do określania protokołu do komunikacji z serwerami oraz zbierająca klucze z serwerów=====================
    public void firstConnection() {
        for (ServerInformation server : collectedServers) {
            String proxyID = checkIsProxyAndGetID(server);
            boolean isProxyConfirmed = (proxyID != null);
            if(isProxyConfirmed) {
                server.protocol = Protocol.TCP;
                proxyMap.put(proxyID, server);
                String command = "GET NAMES " + proxyId;
                String responseViaTCP = sendCommandViaTCP(server, command);
                if(responseViaTCP != null && responseViaTCP.startsWith("OK")) {
                    List<String> keys = extractDataFromGETNAMES(responseViaTCP);
                    for(String key : keys) {
                        keysViaProxy.put(key, proxyID);
                    }
                    System.out.println("[DETECTED] " + server.address+":"+server.port+" -> PROXY with keys: " + keys);
                }
                continue;
            }
            try{
                String responseViaTCP =sendCommandViaTCP(server, "GET NAMES");
                if (responseViaTCP!= null && responseViaTCP.startsWith("OK")) {
                    System.out.println("[DETECTED] " + server.address + ":" + server.port + " -> TCP");
                    server.protocol = Protocol.TCP;
                    List<String> key = extractDataFromGETNAMES(responseViaTCP);
                    for (String keyValue : key) {
                        serversKeyMap.put(keyValue, server);
                    }
                    continue;
                }
            }catch (Exception e) {
                System.err.println("Unable to send command: " + e.getMessage());
            }
            String responseViaUDP = sendCommandViaUDP(server, "GET NAMES");
            if (responseViaUDP!= null && responseViaUDP.startsWith("OK")) {
                System.out.println("[DETECTED] " + server.address + ":" + server.port + " -> UDP");
                server.protocol = Protocol.UDP;
                List<String> key = extractDataFromGETNAMES(responseViaUDP);
                for (String keyValue : key) {
                    serversKeyMap.put(keyValue, server);
                }
                continue;
            }
            System.err.println("[DETECTED] " + server.address + ":" + server.port + " -> UNKNOWN");
        }
    }
    //================== metoda do określenia czy jest server jest proxy =============================
    public String checkIsProxyAndGetID(ServerInformation server) {
            String line = sendCommandViaTCP(server, "IS_PROXY");
            if (line!=null && line.startsWith("YES_PROXY")) {
                server.isProxy = true;
                String [] parts = line.trim().split("\\s+");
                if (parts.length >= 2) {
                    String Id = parts[1];
                    System.out.println("[DETECTED] " + server.address + ":" + server.port + " -> is PROXY (ID: " + Id + ")");
                    return Id;
                }else {
                    System.out.println("[DETECTED] " + server.address + ":" + server.port + " -> is PROXY (No ID provided)");
                    return "UNKNOWN_ID:" + server.address + ":" + server.port;
                }
            }
            return null;
    }
    //================== metoda do wysyłania wiadomości przez TCP =============================
    public String sendCommandViaTCP(ServerInformation server, String command) {
        try(Socket TCPSocket = new Socket()){
        TCPSocket.connect(new InetSocketAddress(server.address, server.port), 2000);
        TCPSocket.setSoTimeout(2000);
        PrintWriter out = new PrintWriter(TCPSocket.getOutputStream(), true);
        BufferedReader in = new BufferedReader(new InputStreamReader(TCPSocket.getInputStream()));
        out.println(command);
        String line = in.readLine();
        return line!=null? line.trim():null;
        }catch (Exception e){
            System.out.println("Unable to connect to " + server.address + ":" + server.port + " via TCP protocol");
            return null;
        }
    }
    //================== metoda do wysyłania wiadomości przez UDP =============================
    public String sendCommandViaUDP(ServerInformation server, String command) {
        try (DatagramSocket UDPSocket = new DatagramSocket()) {
            UDPSocket.setSoTimeout(2000);
            byte[] buffer = (command + " \n").getBytes();
            DatagramPacket UDPPacket = new DatagramPacket(buffer, buffer.length, server.address, server.port);
            UDPSocket.send(UDPPacket);
            buffer = new byte[256];
            UDPPacket = new DatagramPacket(buffer, buffer.length);
            UDPSocket.receive(UDPPacket);
            String line = new String(UDPPacket.getData(), 0, UDPPacket.getLength());
            return line.trim();
    }catch (Exception e) {
            System.out.println("Unable to connect to " + server.address + ":" + server.port + " via UDP protocol");
            return null;
        }
    }
    //================== metoda do wydzielania wartości dla GET NAMES =============================
    public List<String> extractDataFromGETNAMES(String response) {
        List<String> keys = new ArrayList<>();
        if(response==null) {
            return keys;
        }
        String[] parts = response.trim().split("\\s+");
        if(parts.length<3) {
            return keys;
        }
        try{
            keys.addAll(Arrays.asList(parts).subList(2, parts.length));
        }catch (NumberFormatException e) {
            System.out.println("Error parsing key count from response: " + response);
        }
        return keys;
    }
    //================== metoda do wyświetlenia zebranych kluczy =============================
    public void showKeysAndServers(){
        if(serversKeyMap.isEmpty() && keysViaProxy.isEmpty()) {
            System.out.println("No keys found");
        }else{
            System.out.println("\n --- KEYS FOUNDED IN CONNECTED SERVERS ---");
            for(Map.Entry<String, ServerInformation> entry : serversKeyMap.entrySet()) {
                String key  = entry.getKey();
                ServerInformation server = entry.getValue();
                System.out.println("KEY: " +"[" + key + "] ==> Server: " + server.address + ":" + server.port + "]" + " ( " + server.protocol + (server.isProxy ? ", PROXY" : "") + " )");
            }
            for(Map.Entry<String, String> entry : keysViaProxy.entrySet()) {
                String key  = entry.getKey();
                String proxyId = entry.getValue();
                System.out.println("KEY: " +"[" + key + "] ==> Via Proxy: " + proxyId + "]");
            }
            System.out.println("--------------------------------------------");
        }
    }
    //================== metoda do rozpoczęcia nasłuchiwania =============================
    public void startListening(){
        new Thread(this::listenTCP).start();
        new Thread(this::listenUDP).start();
    }
    //================== metoda do łączenia się z klientem przez TCP=============================
    public void listenTCP() {
        try(ServerSocket serverSocket = new ServerSocket(proxyPort)){
            System.out.println("[PROXY] TCP Server listening on port: " + proxyPort);
            while(true){
                Socket clientSocket = serverSocket.accept();
                new Thread(()->handleTCPClient(clientSocket)).start();
            }
        }catch (IOException e){
            System.err.println("[PROXY] TCP Server Error: " + e.getMessage());
        }
    }
    //================== metoda do łączenia się z klientem przez UDP=============================
    public void listenUDP() {
        try(DatagramSocket socket = new DatagramSocket(proxyPort)){
            System.out.println("[PROXY] UDP Server listening on port: " + proxyPort);
            byte[] buffer = new byte[4096];
            while(true){
                DatagramPacket packet= new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);
                handleUDPPacket(socket, packet);
            }
        }catch (IOException e){
            System.err.println("[PROXY] UDP Server Error: " + e.getMessage());
        }
    }
    //================== metoda do obsługi komend wysyłanych przez TCP=============================
    public void handleTCPClient(Socket clientSocket) {
        try(
                Socket socket = clientSocket;
                PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
                BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
                ){
            String command = in.readLine();
            if(command != null) {
                System.out.println("[PROXY] Received command: " + command);
                String response = processCommand(command);
                out.println(response);
                System.out.println("[PROXY] Response: " +  response );
            }
        }catch (IOException e){
            System.err.println("[PROXY] Error handling TCP client: " + e.getMessage());
        }
    }
    //================== metoda do obsługi komend wysyłanych przez UDP=============================
    public void  handleUDPPacket(DatagramSocket clientSocket, DatagramPacket packet) {
        try {
            String command = new String(packet.getData(), 0, packet.getLength());
            System.out.println("[PROXY] Received command: " + command);
            String response = processCommand(command);
            byte[] responseData = (response + " \n").getBytes();
            DatagramPacket responsePacket = new DatagramPacket(responseData, responseData.length,  packet.getAddress(), packet.getPort());
            clientSocket.send(responsePacket);
            System.out.println("[PROXY] Response: " +  response );
        }catch (IOException e){
            System.err.println("[PROXY] Error handling UDP packet: " + e.getMessage());
        }
    }
    //================== metoda do procesowania zapytań =============================
    public String processCommand(String command) {
        if(command == null || command.trim().isEmpty()){
            return "NA";
        }
        String[] parts = command.trim().split("\\s+");
        if(parts.length == 0){
            return "NA";
        }
        String firstCommand = parts[0];
        switch(firstCommand){
            case "IS_PROXY":
                return "YES_PROXY " + proxyId;
            case "GET":
                if(parts.length < 2){
                    return "NA";
                }
                String secondCommand = parts[1];
                if(secondCommand.equals("NAMES")){
                    return handleGetNames();
                }else if(secondCommand.equals("VALUE")){
                    if(parts.length < 3){
                        return "NA";
                    }
                    String key = parts[2];
                    String visited = (parts.length >= 4 && parts[3].startsWith("VISITED")) ? parts[3] : "";
                    return handleGetValue(key, visited);
                }
                return "NA";
            case "SET":
                if(parts.length < 3){
                    return "NA";
                }
                String key = parts[1];
                String value = parts[2];
                String visited = (parts.length >= 4 && parts[3].startsWith("VISITED")) ? parts[3] : "";
                return handleSet(key, value, visited);
            case "QUIT":
                System.out.println("Received QUIT command. Propagating and shutting down...");
                String quitVisited = (parts.length >= 2 && parts[1].startsWith("VISITED")) ? parts[1] : "";
                handleQuit(quitVisited);
                System.exit(0);
                return "";
            default:
                return "NA";
        }
    }
    //================== metoda do obsługi komendy GET NAMES =============================
    public String handleGetNames() {
        Set<String> allKeys = new HashSet<>();
        allKeys.addAll(serversKeyMap.keySet());
        allKeys.addAll(keysViaProxy.keySet());
        if(allKeys.isEmpty()){
            return "OK 0";
        }
        StringBuilder response = new StringBuilder("OK " + allKeys.size());
        for(String key : allKeys){
            response.append(" ").append(key);
        }
        return response.toString();
    }
    //================== metoda do obsługi komendy GET VALUE =============================
    public String handleGetValue(String key, String visitedStr) {

        VisitedProxyResult visitedProxyResult = checkVisitedProxys(visitedStr);
        if(visitedProxyResult.isCycle){
            System.out.println("Cycle detected for key [" + key + "]. Stopping recursion");
            return "NA";
        }

        if(serversKeyMap.containsKey(key)){
            ServerInformation targetServer = serversKeyMap.get(key);
            System.out.println("Key [ " + key + " ] found in map at " + targetServer.address + ":" + targetServer.port);
            String command = "GET VALUE " + key;
            String response;
            if(targetServer.protocol == Protocol.TCP){
                response = sendCommandViaTCP(targetServer, command);
            }else{
                response = sendCommandViaUDP(targetServer, command);
            }
            if(response != null && response.startsWith("OK")){
                return response;
            }else{
                System.out.println("Connection failed to "+targetServer.address+":"+targetServer.port);
                serversKeyMap.remove(key);
                targetServer.protocol = Protocol.UNKNOWN;
            }
        }
        if(keysViaProxy.containsKey(key)){
            String proxyIdRoute = keysViaProxy.get(key);
            if(!visitedProxyResult.visitedProxys.contains(proxyIdRoute)){
                ServerInformation proxyServer = proxyMap.get(proxyIdRoute);
                if(proxyServer != null){
                    System.out.println("Key ["+key+"] known to be at proxy " + proxyIdRoute);
                    String command = "GET VALUE " + key + " " + visitedProxyResult.newVisitedProxys;
                    String response = sendCommandViaTCP(proxyServer, command);
                    if(response != null && response.startsWith("OK")){
                        return response;
                    }else{
                        System.out.println("Proxy "+proxyIdRoute+" failed to return value");
                        keysViaProxy.remove(key);
                    }
                }
            }
        }

        System.out.println("Key [ " + key + " ] not found locally. Broadcasting to neighbors...");
        for(Map.Entry<String, ServerInformation> entry : proxyMap.entrySet()){
            String neighborId = entry.getKey();
            ServerInformation neighborServer = entry.getValue();
            if(visitedProxyResult.visitedProxys.contains(neighborId)){
                System.out.println("Skipping already visited proxy: " + neighborId);
                continue;
            }
            String command = "GET VALUE " + key + " " + visitedProxyResult.newVisitedProxys;
            String response = sendCommandViaTCP(neighborServer, command);
            if(response != null && response.startsWith("OK")){
                keysViaProxy.put(key, neighborId);
                return response;
            }
        }
        return "NA";
    }
    //================== metoda do obsługi komendy SET VALUE =============================
    public String handleSet(String key, String value, String visitedStr) {

        VisitedProxyResult visitedProxyResult = checkVisitedProxys(visitedStr);
        if(visitedProxyResult.isCycle){
            System.out.println("Cycle detected for key [" + key + "]. Stopping recursion");
            return "NA";
        }

        if(serversKeyMap.containsKey(key)){
            ServerInformation targetServer = serversKeyMap.get(key);
            String command = "SET " + key + " " + value;
            if(targetServer.protocol == Protocol.TCP){
                return sendCommandViaTCP(targetServer, command);
            }else{
                return sendCommandViaUDP(targetServer, command);
            }
        }

        if(keysViaProxy.containsKey(key)){
            String proxyIdRoute = keysViaProxy.get(key);
            if(!visitedProxyResult.visitedProxys.contains(proxyIdRoute)){
                ServerInformation proxyServer = proxyMap.get(proxyIdRoute);
                if(proxyServer != null){
                    System.out.println("Key ["+key+"] known to be at proxy " + proxyIdRoute);
                    String command = "SET " + key + " " + value + " " + visitedProxyResult.newVisitedProxys;
                    String response = sendCommandViaTCP(proxyServer, command);
                    if(response != null && response.startsWith("OK")){
                        return response;
                    }else{
                        System.out.println("Proxy "+proxyIdRoute+" failed to set value");
                        keysViaProxy.remove(key);
                    }
                }
            }
        }

        for(Map.Entry<String, ServerInformation> entry : proxyMap.entrySet()){
            String neighborId = entry.getKey();
            ServerInformation neighborServer = entry.getValue();
            if(visitedProxyResult.visitedProxys.contains(neighborId)){
                continue;
            }
            String command = "SET " + key + " " + value + " " + visitedProxyResult.newVisitedProxys;
            String response = sendCommandViaTCP(neighborServer, command);
            if(response != null && response.startsWith("OK")){
                return response;
            }
        }
        return "NA";
    }
    //================== metoda do obsługi komendy QUIT =============================
    public void handleQuit(String visitedStr) {
        VisitedProxyResult visitedProxyResult = checkVisitedProxys(visitedStr);
        System.out.println("Shutting down connected servers...");
        for(ServerInformation server : collectedServers){
            try{
                if(server.isProxy){
                    String proxyIdToCheck = null;
                    for(Map.Entry<String, ServerInformation> entry : proxyMap.entrySet()){
                        if(entry.getValue().equals(server)){
                            proxyIdToCheck = entry.getKey();
                            break;
                        }
                    }
                    if(proxyIdToCheck != null && visitedProxyResult.visitedProxys.contains(proxyIdToCheck)){
                        System.out.println("Skipping already visited proxy: " + proxyIdToCheck);
                        continue;
                    }
                    sendCommandViaTCP(server, "QUIT " + visitedProxyResult.newVisitedProxys);
                } else if (server.protocol == Protocol.TCP) {
                    sendCommandViaTCP(server, "QUIT");
                }else if (server.protocol == Protocol.UDP) {
                    try(DatagramSocket socket = new DatagramSocket()){
                        byte[] buffer = ("QUIT \n").getBytes();
                        DatagramPacket packet = new DatagramPacket(buffer, buffer.length, server.address, server.port);
                        socket.send(packet);
                    }catch (IOException e){
                        System.out.println("Error while sending QUIT packet");
                    }
                }
            }catch(Exception e){
                System.err.println("Error while shutting down connected server: " + server.address +  ":" + server.port);
            }
        }
    }
    //================== metoda do próby ponownego połączenia z serwerami =============================
    public void reconnectingServers(){
        new Thread(()->{
            System.out.println("[MONITOR] Reconnecting servers... (checking every 1 seconds)]");
            while(true){
                try{
                    Thread.sleep(1000);
                    boolean anyServerRestored = false;
                    for(ServerInformation server : collectedServers){
                        if(server.protocol == Protocol.UNKNOWN){
                            String remoteProxyId = checkIsProxyAndGetID(server);
                            if(remoteProxyId != null){
                                server.isProxy = true;
                                server.protocol = Protocol.TCP;
                                proxyMap.put(remoteProxyId, server);
                                System.out.println("[MONITOR] Connection restored with proxy " + remoteProxyId);
                                String command = "GET NAMES " + proxyId;
                                String response = sendCommandViaTCP(server, command);
                                if(response != null && response.startsWith("OK")){
                                    List<String> keys = extractDataFromGETNAMES(response);
                                    for(String key : keys){
                                        keysViaProxy.put(key, remoteProxyId);
                                    }
                                    System.out.println("[MONITOR] Keys via proxy updated: "+ keys);
                                }
                                anyServerRestored = true;
                                continue;
                            }
                            String tcpResponse = sendCommandViaTCP(server, "GET NAMES");
                            if(tcpResponse != null && tcpResponse.startsWith("OK")){
                                server.protocol = Protocol.TCP;
                                List<String> keys = extractDataFromGETNAMES(tcpResponse);
                                for(String key : keys){
                                    serversKeyMap.put(key, server);
                                }
                                System.out.println("[MONITOR] TCP Server restored: "+ server.address+ ", keys: " +keys);
                                anyServerRestored = true;
                                continue;
                            }
                            String udpResponse = sendCommandViaUDP(server, "GET NAMES");
                            if(udpResponse != null && udpResponse.startsWith("OK")){
                                server.protocol = Protocol.UDP;
                                List<String> keys = extractDataFromGETNAMES(udpResponse);
                                for(String key : keys){
                                    serversKeyMap.put(key, server);
                                }

                                System.out.println("[MONITOR] UDP Server restored: "+ server.address+ ", keys: " +keys);
                                anyServerRestored = true;
                            }
                        }
                    }
                    if(anyServerRestored){
                        updateProxyKeyInformation();
                    }
                }catch(InterruptedException e){
                    System.err.println("[MONITOR] Interrupted while recovering servers");
                    break;
                }
            }
        }).start();
    }
    //================== metoda do aktualizacji kluczy po ponownym połączeniu =============================
    public void updateProxyKeyInformation(){
        for(Map.Entry<String, ServerInformation> entry : proxyMap.entrySet()){
            String remoteProxyId = entry.getKey();
            ServerInformation server = entry.getValue();
            String command = "GET NAMES " + this.proxyId;
            String response = sendCommandViaTCP(server, command);
            if(response != null && response.startsWith("OK")){
                List<String> keys = extractDataFromGETNAMES(response);
                for(String key : keys){
                    if(!keysViaProxy.containsKey(key) && !serversKeyMap.containsKey(key)){
                        keysViaProxy.put(key, remoteProxyId);
                    }
                }
            }
        }
    }
    //================== metoda pomocnicza do wykrywania cykli  =============================
    public VisitedProxyResult checkVisitedProxys(String visitedStr){
        Set<String> visited = new HashSet<>();
        if(visitedStr != null && visitedStr.startsWith("VISITED:")){
            String ids = visitedStr.replace("VISITED:", "");
            if(!ids.isEmpty()){
                for(String id : ids.split(";")){
                    if(!id.isEmpty()){
                        visited.add(id);
                    }
                }
            }
        }
        boolean isCycle = visited.contains(this.proxyId);
        visited.add(this.proxyId);
        StringBuilder newVisitedStr = new StringBuilder("VISITED:");
        for(String id : visited){
            newVisitedStr.append(id).append(";");
        }
        return new VisitedProxyResult(visited, newVisitedStr.toString(), isCycle);
    }
    //========================== Klasa i enum ==========================

    public static class ServerInformation {

        public InetAddress address;
        public int port;
        public Protocol protocol;
        public boolean isProxy;

        public ServerInformation(InetAddress address, int port, Protocol protocol, boolean isProxy) {
            this.address = address;
            this.port = port;
            this.protocol = protocol;
            this.isProxy = isProxy;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) return false;
            ServerInformation that = (ServerInformation) o;
            return port == that.port && Objects.equals(address, that.address);
        }

        @Override
        public int hashCode() {
            return Objects.hash(address, port);
        }

        @Override
        public String toString() {
            return "ServerInformation{" +
                    "address=" + address +
                    ", port=" + port +
                    ", protocol=" + protocol +
                    ", isProxy=" + isProxy +
                    '}';
        }

    }

    public static class VisitedProxyResult{
        public Set<String> visitedProxys;
        public String newVisitedProxys;
        public boolean isCycle;
        public VisitedProxyResult(Set<String> visitedProxys, String newVisitedProxys, boolean isCycle) {
            this.visitedProxys = visitedProxys;
            this.newVisitedProxys = newVisitedProxys;
            this.isCycle = isCycle;
        }

    }

    public enum Protocol {
        TCP,UDP,UNKNOWN;
    }

}
