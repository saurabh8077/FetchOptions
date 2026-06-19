package com.main;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

public class KiteWebSocketFeed {

    private static final String WS_URL = "wss://ws.zerodha.com/?api_key=kitefront&user_id=TV3747&enctoken=1oaRIUIpYVZzDAPOrcLtRYKAVtPRU%2B5vpA832rDW5yUxYqqng3FSjq6qfOomt9cGHYb8qOn8FMsx9jQcCBrONovb9yRDBsDIGMYeaxJsyl2B9zZMaN%2FoAg%3D%3D&uid=1781797163896&user-agent=kite3-web&version=3.0.0";
    
    public static final ConcurrentHashMap<Integer, KiteData> latestData = new ConcurrentHashMap<>();
    private static WebSocket activeWebSocket = null;
    private static final java.util.Set<Integer> activeTokens = ConcurrentHashMap.newKeySet();

    public static class KiteData {
        public int token;
        public double ltp;
        public int volume;
        public double open, high, low, close;
        public List<DepthItem> bids = new ArrayList<>();
        public List<DepthItem> asks = new ArrayList<>();
    }
    
    public static class DepthItem {
        public int qty;
        public double price;
        public int orders;
    }

    public static void start() {
        if (activeWebSocket != null) return;
        
        try {
            System.out.println("Connecting to Kite WebSocket...");
            HttpClient client = HttpClient.newHttpClient();
            client.newWebSocketBuilder()
                .buildAsync(URI.create(WS_URL), new WebSocket.Listener() {
                    
                    private ByteBuffer accumulator = ByteBuffer.allocate(32768);

                    @Override
                    public void onOpen(WebSocket webSocket) {
                        System.out.println("WebSocket Connected Successfully!");
                        activeWebSocket = webSocket;
                        
                        java.util.concurrent.CompletableFuture<WebSocket> future = java.util.concurrent.CompletableFuture.completedFuture(webSocket);
                        
                        if (!activeTokens.isEmpty()) {
                            List<Integer> toSubscribe = new ArrayList<>(activeTokens);
                            String subMsg = "{\"a\":\"subscribe\",\"v\":" + toSubscribe.toString() + "}";
                            System.out.println("Queued subscribe (onOpen): " + subMsg);
                            future = future.thenCompose(ws -> ws.sendText(subMsg, true));
                            
                            String modeMsg = "{\"a\":\"mode\",\"v\":[\"full\"," + toSubscribe.toString() + "]}";
                            System.out.println("Queued mode (onOpen): " + modeMsg);
                            future = future.thenCompose(ws -> ws.sendText(modeMsg, true));
                        }
                        
                        future.thenRun(() -> {
                            webSocket.request(1);
                        });
                    }

                    @Override
                    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                        return WebSocket.Listener.super.onText(webSocket, data, last);
                    }

                    @Override
                    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
                        try {
                            if (accumulator.remaining() < data.remaining()) {
                                ByteBuffer newBuf = ByteBuffer.allocate(accumulator.capacity() + data.capacity() * 2);
                                accumulator.flip();
                                newBuf.put(accumulator);
                                accumulator = newBuf;
                            }
                            accumulator.put(data);
                            
                            if (last) {
                                accumulator.flip();
                                parseBinaryFeed(accumulator);
                                accumulator.clear();
                            }
                        } catch (Exception e) {
                            System.err.println("Failed to parse binary frame: " + e.getMessage());
                            accumulator.clear();
                        }
                        return WebSocket.Listener.super.onBinary(webSocket, data, last);
                    }

                    @Override
                    public void onError(WebSocket webSocket, Throwable error) {
                        System.err.println("WebSocket Error: " + error.getMessage());
                        error.printStackTrace();
                        activeWebSocket = null;
                    }

                    @Override
                    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
                        System.out.println("WebSocket Closed: " + statusCode + " | Reason: " + reason);
                        activeWebSocket = null;
                        return null;
                    }
                });
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public static void subscribe(int token) {
        subscribeBulk(Collections.singletonList(token));
    }

    public static void subscribeBulk(List<Integer> newTokens) {
        if (activeWebSocket != null) {
            List<Integer> toUnsubscribe = new ArrayList<>();
            for (Integer t : activeTokens) {
                if (!newTokens.contains(t)) toUnsubscribe.add(t);
            }
            
            List<Integer> toSubscribe = new ArrayList<>();
            for (Integer t : newTokens) {
                if (!activeTokens.contains(t)) toSubscribe.add(t);
            }
            
            java.util.concurrent.CompletableFuture<WebSocket> future = java.util.concurrent.CompletableFuture.completedFuture(activeWebSocket);
            
            if (!toUnsubscribe.isEmpty()) {
                String unsubMsg = "{\"a\":\"unsubscribe\",\"v\":" + toUnsubscribe.toString() + "}";
                System.out.println("Sending unsubscribe: " + unsubMsg);
                future = future.thenCompose(ws -> ws.sendText(unsubMsg, true));
                activeTokens.removeAll(toUnsubscribe);
            }
            
            if (!toSubscribe.isEmpty()) {
                String subMsg = "{\"a\":\"subscribe\",\"v\":" + toSubscribe.toString() + "}";
                System.out.println("Sending subscribe: " + subMsg);
                future = future.thenCompose(ws -> ws.sendText(subMsg, true));
                
                String modeMsg = "{\"a\":\"mode\",\"v\":[\"full\"," + toSubscribe.toString() + "]}";
                System.out.println("Sending mode: " + modeMsg);
                future = future.thenCompose(ws -> ws.sendText(modeMsg, true));
                
                activeTokens.addAll(toSubscribe);
            }
            
            future.exceptionally(e -> {
                System.err.println("Error sending WebSocket message: " + e.getMessage());
                return null;
            });
            
        } else {
            activeTokens.clear();
            activeTokens.addAll(newTokens);
            System.out.println("Queued " + newTokens.size() + " subscriptions for when WebSocket connects.");
        }
    }

    private static void parseBinaryFeed(ByteBuffer buffer) {
        buffer.order(ByteOrder.BIG_ENDIAN);
        if (buffer.remaining() < 2) return;
        short numPackets = buffer.getShort();
        System.out.println("Received binary frame with " + numPackets + " packets.");
        
        for (int i = 0; i < numPackets; i++) {
            if (buffer.remaining() < 2) break;
            short packetLength = buffer.getShort();
            
            if (buffer.remaining() < packetLength) break;
            
            int startPos = buffer.position();
            
            if (packetLength >= 8) {
                int token = buffer.getInt(startPos);
                System.out.println(" -> Packet " + (i+1) + ": Length = " + packetLength + " bytes, Token = " + token);
                
                KiteData data = latestData.getOrDefault(token, new KiteData());
                data.token = token;
                data.ltp = buffer.getInt(startPos + 4) / 100.0;
                
                if (packetLength == 184 || packetLength == 164) { // Full Quote Mode
                    data.volume = buffer.getInt(startPos + 16);
                    data.open = buffer.getInt(startPos + 28) / 100.0;
                    data.high = buffer.getInt(startPos + 32) / 100.0;
                    data.low = buffer.getInt(startPos + 36) / 100.0;
                    data.close = buffer.getInt(startPos + 40) / 100.0;
                    
                    int depthStart = (packetLength == 184) ? 64 : 44;
                    int bidsStart = depthStart;
                    int asksStart = depthStart + 60;
                    
                    // Parse 5 Bids (Atomically assign to avoid ConcurrentModificationException)
                    List<DepthItem> newBids = new ArrayList<>();
                    for (int j = 0; j < 5; j++) {
                        DepthItem bid = new DepthItem();
                        bid.qty = buffer.getInt(startPos + bidsStart + (j * 12));
                        bid.price = buffer.getInt(startPos + bidsStart + 4 + (j * 12)) / 100.0;
                        bid.orders = buffer.getShort(startPos + bidsStart + 8 + (j * 12));
                        newBids.add(bid);
                    }
                    data.bids = newBids;
                    
                    // Parse 5 Asks
                    List<DepthItem> newAsks = new ArrayList<>();
                    for (int j = 0; j < 5; j++) {
                        DepthItem ask = new DepthItem();
                        ask.qty = buffer.getInt(startPos + asksStart + (j * 12));
                        ask.price = buffer.getInt(startPos + asksStart + 4 + (j * 12)) / 100.0;
                        ask.orders = buffer.getShort(startPos + asksStart + 8 + (j * 12));
                        newAsks.add(ask);
                    }
                    data.asks = newAsks;
                }
                
                latestData.put(token, data);
            }
            
            buffer.position(startPos + packetLength);
        }
    }
}
