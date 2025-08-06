package com.qizhu.iot.mqtt.controller;

import com.qizhu.iot.mqtt.listener.MqttListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/mqtt")
public class MqttController {

    @Autowired
    private MqttListener listener;


    @GetMapping("/send/{open}")
    public void send(@PathVariable String open) {
        listener.send("mid", "/gw/ctr/gw000100101085", open);
    }

}
