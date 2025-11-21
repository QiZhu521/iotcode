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

import java.text.DecimalFormat;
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
                    String currentA = dataValue.substring(48, 56);
                    String currentB = dataValue.substring(56, 64);
                    String currentC = dataValue.substring(64, 72);
                    String voltageA = dataValue.substring(136, 140);
                    String voltageB = dataValue.substring(140, 144);
                    String voltageC = dataValue.substring(144, 148);
                    JSONArray array = new JSONArray();
                    JSONObject currentAObject = new JSONObject();
                    currentAObject.put("id", "currentA");
                    int intCurrentA = Integer.parseInt(currentA, 16) / 10;
                    currentAObject.put("value", intCurrentA);
                    JSONObject currentBObject = new JSONObject();
                    currentBObject.put("id", "currentB");
                    int intCurrentB = Integer.parseInt(currentB, 16) / 10;
                    currentBObject.put("value", intCurrentB);
                    JSONObject currentCObject = new JSONObject();
                    currentCObject.put("id", "currentC");
                    int intCurrentC = Integer.parseInt(currentC, 16) / 10;
                    currentCObject.put("value", intCurrentC);
                    JSONObject voltageAObject = new JSONObject();
                    voltageAObject.put("id", "voltageA");
                    int intVoltageA = Integer.parseInt(voltageA, 16) / 10;
                    voltageAObject.put("value", intVoltageA);
                    JSONObject voltageBObject = new JSONObject();
                    voltageBObject.put("id", "voltageB");
                    int intVoltageB = Integer.parseInt(voltageB, 16) / 10;
                    voltageBObject.put("value",intVoltageB);
                    JSONObject voltageCObject = new JSONObject();
                    voltageCObject.put("id", "voltageC");
                    int intVoltageC = Integer.parseInt(voltageC, 16) / 10;
                    voltageCObject.put("value", intVoltageC);

                    //能耗计算  电流*电压*时间(目前是30S)/3600000(因为是秒级上报)
                    DecimalFormat df = new DecimalFormat("#.#####");
                    JSONObject powerLevelAObject = new JSONObject();
                    powerLevelAObject.put("id", "powerLevelA");
                    double doublePowerLevelAObject = (intCurrentA * intVoltageA * 30) / 3600000.0;
                    powerLevelAObject.put("value",Double.parseDouble(df.format(doublePowerLevelAObject)) );

                    JSONObject powerLevelBObject = new JSONObject();
                    powerLevelBObject.put("id", "powerLevelB");
                    double doublePowerLevelBObject = (intCurrentB * intVoltageB * 30) / 3600000.0;
                    powerLevelBObject.put("value",Double.parseDouble(df.format(doublePowerLevelBObject)) );

                    JSONObject powerLevelCObject = new JSONObject();
                    powerLevelCObject.put("id", "voltageC");
                    double doublePowerLevelCObject = (intCurrentC * intVoltageC * 30) / 3600000.0;
                    powerLevelCObject.put("value",Double.parseDouble(df.format(doublePowerLevelCObject)) );

                    JSONObject powerLevelAllObject = new JSONObject();
                    powerLevelAllObject.put("id", "powerLevelAll");
                    powerLevelAllObject.put("value", Double.parseDouble(df.format(doublePowerLevelAObject))+Double.parseDouble(df.format(doublePowerLevelBObject))+Double.parseDouble(df.format(doublePowerLevelCObject)));
                    array.add(currentAObject);
                    array.add(currentBObject);
                    array.add(currentCObject);
                    array.add(voltageAObject);
                    array.add(voltageBObject);
                    array.add(voltageCObject);
                    array.add(powerLevelAObject);
                    array.add(powerLevelBObject);
                    array.add(powerLevelCObject);
                    array.add(powerLevelAllObject);
                    MqttClient iot = MqttListener.clientMap.get("iot");
                    MqttMessage replyMessage = new MqttMessage(array.toJSONString().getBytes());
                    replyMessage.setQos(1);
                    String replyTopic = String.format("/12/%s/property/post", addr);
                    iot.publish(replyTopic, replyMessage);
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
