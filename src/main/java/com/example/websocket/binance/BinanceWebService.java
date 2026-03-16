package com.example.websocket.binance;

import jakarta.annotation.PreDestroy;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class BinanceWebService {

    private static final String BINANCE_MULTI_STREAM_URL =
            "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/bnbusdt@trade";

    private final Map<String, AtomicReference<String>> lastTradeBySymbol = new ConcurrentHashMap<>();

    private WebSocketClient webSocketClient;

    public BinanceWebService() {
        lastTradeBySymbol.put("btcusdt", new AtomicReference<>());
        lastTradeBySymbol.put("ethusdt", new AtomicReference<>());
        lastTradeBySymbol.put("bnbusdt", new AtomicReference<>());
    }

    public synchronized void startTradeStream(){
        try{
            if (webSocketClient != null && webSocketClient.isOpen()) {
                return;
            }
            webSocketClient = new WebSocketClient(new URI(BINANCE_MULTI_STREAM_URL)) {

                @Override
                public void onOpen(ServerHandshake serverHandshake) {
                    System.out.println("Binance Bağlantısı Başarıyla Başlatıldı");
                }

                @Override
                public void onMessage(String s) {
                    handleIncomingMessage(s);
                }

                @Override
                public void onClose(int i, String s, boolean b) {
                    System.out.println("Binance WebSocket bağlantısı kapandı. Code: "
                            + i + " Reason: " + s + " Remote: " + b);
                }

                @Override
                public void onError(Exception e) {
                    System.out.println("Binance WebSocket hata: " + e.getMessage());
                }
            };
            webSocketClient.connect();
        } catch (URISyntaxException e) {
            throw new RuntimeException(e);
        }
    }
    public String getLastTradeJson(String symbol){
        if (symbol == null) {
            return null;
        }

        String lowerCaseSymbol = symbol.toLowerCase();
        AtomicReference<String> reference = lastTradeBySymbol.get(lowerCaseSymbol);

        if (reference == null) {
            return null;
        }

        return reference.get();
    }

    private void handleIncomingMessage(String message) {
        if (message == null || message.isEmpty()) {
            return;
        }

        try {
            // Basit JSON parse: {"stream":"btcusdt@trade","data":{...}}
            int streamIndex = message.indexOf("\"stream\"");
            int dataIndex = message.indexOf("\"data\"");

            if (streamIndex == -1 || dataIndex == -1) {
                return;
            }

            int streamValueStart = message.indexOf("\"", streamIndex + 8);
            int streamValueEnd = message.indexOf("\"", streamValueStart + 1);

            if (streamValueStart == -1 || streamValueEnd == -1) {
                return;
            }

            String streamValue = message.substring(streamValueStart + 1, streamValueEnd);
            String[] parts = streamValue.split("@");

            if (parts.length == 0) {
                return;
            }

            String symbol = parts[0].toLowerCase();

            int dataObjectStart = message.indexOf("{", dataIndex);
            int lastBraceIndex = message.lastIndexOf("}");

            if (dataObjectStart == -1 || lastBraceIndex == -1 || lastBraceIndex <= dataObjectStart) {
                return;
            }

            int dataObjectEnd = lastBraceIndex - 1;

            if (dataObjectEnd <= dataObjectStart) {
                return;
            }

            String dataJson = message.substring(dataObjectStart, dataObjectEnd + 1);

            AtomicReference<String> reference = lastTradeBySymbol.get(symbol);

            if (reference != null) {
                reference.set(dataJson);
                System.out.println("Gelen Son Mesaj (" + symbol + "): " + dataJson);
            }
        } catch (Exception e) {
            System.out.println("Mesaj işlenirken hata: " + e.getMessage());
        }
    }

    @PreDestroy
    private synchronized void ShutDown(){
        if(webSocketClient!=null){
            try {
                webSocketClient.close();
            }
            catch(Exception e){

            }
        }
    }

}
