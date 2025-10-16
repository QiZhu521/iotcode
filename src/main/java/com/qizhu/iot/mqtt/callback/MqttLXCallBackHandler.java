package com.qizhu.iot.mqtt.callback;

import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.qizhu.iot.mqtt.listener.MqttListener;
import org.apache.tomcat.util.buf.HexUtils;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * 接收良信数据
 */
public class MqttLXCallBackHandler implements MqttCallback {

    private static final Logger log = LoggerFactory.getLogger(MqttIotCallBackHandler.class);

    private MqttClient client;

    private int num = 10000000;


    public MqttLXCallBackHandler(MqttClient client) {
        this.client = client;
    }

    @Override
    public void connectionLost(Throwable throwable) {

    }

    @Override
    public void messageArrived(String topic, MqttMessage mqttMessage) throws Exception {
        String s = new String(mqttMessage.getPayload());
        JSONObject parsed = JSONObject.parseObject(s);
        JSONObject params = parsed.getJSONObject("params");
        String dataHead = params.getString("DataHead");
        String dataTag = params.getString("DataTag");
        String megTag = params.getString("MegTag");
        if (dataHead.equals("fd")) {
            if ("01".equals(dataTag)) {
                if ("04".equals(megTag)) {
                    // 基础数据上报
                    String dataValue = params.getString("DataValue");
                    String addr = dataValue.substring(0, 2);
//                    String voltageA = dataValue.substring(47, 56);
                    String currentA = dataValue.substring(48, 56);
                    String currentB = dataValue.substring(56, 64);
                    String currentC = dataValue.substring(64, 72);
                    String voltageA = dataValue.substring(136, 140);
                    String voltageB = dataValue.substring(140, 144);
                    String voltageC = dataValue.substring(144, 148);
                    JSONArray array = new JSONArray();
                    JSONObject currentAObject = new JSONObject();
                    currentAObject.put("id", "currentA");
                    currentAObject.put("value", Integer.parseInt(currentA, 16));
                    JSONObject currentBObject = new JSONObject();
                    currentBObject.put("id", "currentB");
                    currentBObject.put("value", Integer.parseInt(currentB, 16));
                    JSONObject currentCObject = new JSONObject();
                    currentCObject.put("id", "currentC");
                    currentCObject.put("value", Integer.parseInt(currentC, 16));
                    JSONObject voltageAObject = new JSONObject();
                    voltageAObject.put("id", "voltageA");
                    voltageAObject.put("value", Integer.parseInt(voltageA, 16));
                    JSONObject voltageBObject = new JSONObject();
                    voltageBObject.put("id", "voltageB");
                    voltageBObject.put("value", Integer.parseInt(voltageB, 16));
                    JSONObject voltageCObject = new JSONObject();
                    voltageCObject.put("id", "voltageC");
                    voltageCObject.put("value", Integer.parseInt(voltageC, 16));
                    array.add(currentAObject);
                    array.add(currentBObject);
                    array.add(currentCObject);
                    array.add(voltageAObject);
                    array.add(voltageBObject);
                    array.add(voltageCObject);
                    MqttClient iot = MqttListener.clientMap.get("iot");
                    MqttMessage replyMessage = new MqttMessage(array.toJSONString().getBytes());
                    replyMessage.setQos(1);
                    String replyTopic = String.format("/12/%s/property/post", addr);
                    iot.publish(replyTopic, replyMessage);
//                    System.out.println("replyTopic = " + replyTopic);
//                    System.out.println("replyMessage = " + array);
                } else if ("03".equals(megTag)) {
                    // 变位数据上报
                    String dataValue = params.getString("DataValue");
                    log.info(dataValue);
                    List<String> dataValues = splitByLength(dataValue, 104);
                    for (String value : dataValues) {
                        String state = value.substring(64, 68);
                        String addr = value.substring(0, 2);
                        int i = Integer.parseInt(state, 16);
                        int j = Integer.parseInt("0060", 16);
                        String result = Integer.toHexString(i & j);
                        JSONObject jsonObject = new JSONObject();
                        jsonObject.put("id", "state");
                        jsonObject.put("value", "20".equals(result) ? "1" : "0");
                        JSONArray array = new JSONArray();
                        array.add(jsonObject);
                        MqttClient iot = MqttListener.clientMap.get("iot");
                        MqttMessage replyMessage = new MqttMessage(array.toJSONString().getBytes());
                        replyMessage.setQos(1);
                        String replyTopic = String.format("/12/%s/property/post", addr);
                        iot.publish(replyTopic, replyMessage);
                    }

                }
            }
        }

    }

    public static List<String> splitByLength(String input, int chunkSize) {
        List<String> chunks = new ArrayList<>();
        for (int i = 0; i < input.length(); i += chunkSize) {
            chunks.add(input.substring(i, Math.min(input.length(), i + chunkSize)));
        }
        return chunks;
    }


    @Override
    public void deliveryComplete(IMqttDeliveryToken iMqttDeliveryToken) {

    }

}
