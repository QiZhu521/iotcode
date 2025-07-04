package com.qizhu.iot.mqtt.callback;

import com.alibaba.fastjson2.JSONObject;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;

public class MqttCallbackHandler implements org.eclipse.paho.client.mqttv3.MqttCallback {

    private MqttClient client;

    public MqttCallbackHandler(MqttClient client) {
        this.client = client;
    }

    @Override
    public void connectionLost(Throwable cause) {
        // 处理连接丢失
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) throws Exception {
        System.out.println("topic = " + topic);
        System.out.println("message = " + message);
        try {
            if (!client.isConnected()) {
                client.connect(); // 重新连接
            }
            JSONObject object = new JSONObject();
            object.put("success", "true");
            MqttMessage newMessage = new MqttMessage(object.toString().getBytes());
            newMessage.setQos(1);
            String newTopic = "/iot/1";
            client.publish(newTopic, newMessage);
        } catch (MqttException e) {
        }
    }

    @Override
    public void deliveryComplete(org.eclipse.paho.client.mqttv3.IMqttDeliveryToken token) {
        // 处理消息发送完成
    }

}