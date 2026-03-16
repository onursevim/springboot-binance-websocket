package com.example.websocket.binance;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("api/binance")
public class BinanceController {
   private final BinanceWebService binanceWebService;

    public BinanceController(BinanceWebService binanceWebService) {
        this.binanceWebService = binanceWebService;
    }

    @GetMapping("/start")
    public ResponseEntity<String> startStream(){
        binanceWebService.startTradeStream();
        return ResponseEntity.ok("Binance multi-stream başlatıldı. Semboller: BTCUSDT, ETHUSDT, BNBUSDT");
    }
    @GetMapping("/Last-trade")
    public ResponseEntity<String> getLastTrade(@RequestParam String symbol){
        String lastTradeJson = binanceWebService.getLastTradeJson(symbol);

        if (lastTradeJson == null) {
            return ResponseEntity.noContent().build();
        }

        return ResponseEntity.ok(lastTradeJson);
    }


}
