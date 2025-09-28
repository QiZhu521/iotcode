package com.qizhu.iot.mqtt.listener;

import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.qizhu.iot.mqtt.callback.MqttIotCallBackHandler;
import com.qizhu.iot.mqtt.callback.MqttLXCallBackHandler;
import com.qizhu.iot.mqtt.callback.MqttMidCallbackHandler;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import javax.annotation.PostConstruct;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Set;

@Component
public class MqttListener {

    private static final Logger log = LoggerFactory.getLogger(MqttListener.class);
    public static HashMap<String, MqttClient> clientMap = new HashMap<>();
    private static LocalDateTime target = LocalDateTime.of(2025, 8, 7, 0, 0, 0);


    // 从emqx接受
    @PostConstruct
    public void initMid() throws MqttException {

        String clientId = System.currentTimeMillis() + "qz";
        MqttClient client = new MqttClient("tcp://192.168.1.24:2088", clientId, new MemoryPersistence());
        MqttConnectOptions options = getMqttConnectOptions();
        client.setCallback(new MqttMidCallbackHandler(client));
        client.connect(options);
        String[] topics = {"/gw/#", "v5/#", "LN/DZCloud/NDB5E/DataChange/#"};
        client.subscribe(topics);
        clientMap.put("mid", client);
        log.info("上报监听成功");
    }

    @PostConstruct
    public void initLX() throws MqttException {

        String clientId = System.currentTimeMillis() + "qz";
        MqttClient client = new MqttClient("tcp://ln-dz-mqtt.sh-liangxin.com:1883", clientId, new MemoryPersistence());
        MqttConnectOptions options = getMqttConnectOptions();
        client.setCallback(new MqttLXCallBackHandler(client));
        options.setUserName("Nader");
        options.setPassword("Nader@123".toCharArray());
        client.connect(options);
        String[] topics = {"LN/DZCloud/NDB5E/DataChange/861397079529507000"};
        client.subscribe(topics);
        clientMap.put("lx", client);
        log.info("良信上报监听成功");
    }



    // 从iot接收
    @PostConstruct
    public void initIot() throws MqttException {
//        if (LocalDateTime.now().isBefore(target)) {
        String clientId = "S&64&31&1";
        MqttClient client = new MqttClient("tcp://61.171.101.117:1883", clientId, new MemoryPersistence());
        MqttConnectOptions options = getMqttConnectOptions();
        options.setUserName("yanfan");
        options.setPassword("P09L077573X04094".toCharArray());
        client.setCallback(new MqttIotCallBackHandler(client));
        client.connect(options);
        String[] topics = {"/37/#", "/38/#" ,"/31/#"};
        client.subscribe(topics);
        clientMap.put("iot", client);
        log.info("下发监听成功");
//        }
    }

    private MqttConnectOptions getMqttConnectOptions() {
        //创建连接参数配置
        MqttConnectOptions options = new MqttConnectOptions();
        //是否清除会话
        options.setCleanSession(true);
        //心跳间隔
        options.setKeepAliveInterval(60);
        //连接超时时间
        options.setConnectionTimeout(60);
        //是否自动重连
        options.setAutomaticReconnect(true);
        return options;
    }


    public void send(String type, String topic, String message) {
        // 发送给灯
        if ("mid".equals(type)) {
            MqttClient client = clientMap.get("mid");
            try {
//                if (!client.isConnected()) {
//                    client.connect(); // 重新连接
//                    client.subscribe("/gw/#");
//                }
//                JSONObject object = JSONObject.parse("{\"sw\":1,\"ctrlType\":1,\"commander\":1,\"ld\":1,\"addr\":\"5000074B\"}");
//                object.put("sw", Integer.valueOf(message));
                if (!client.isConnected()) {
                    client.connect(); // 重新连接
                    client.subscribe("v5/#");
                }
                JSONObject object = JSONObject.parseObject("{\n" +
                        "\"device\": \"B84D43EA6F99\",\n" +
                        "\"data\": {\n" +
                        "    \"id\": 1,\n" +
                        "    \"method\": \"unicast\",\n" +
                        "    \"params\": {\n" +
                        "        \"cmd\": \"set\",\n" +
                        "        \"aia\": {\n" +
                        "            \"await\": 0\n" +
                        "        },\n" +
                        "        \"args\": {\n" +
                        "            \"dp\": {\n" +
                        "                \"duty0\": 50,\n" +
                        "                \"pa0\": 0\n" +
                        "            }\n" +
                        "        }\n" +
                        "    }\n" +
                        "}\n" +
                        "}");
                JSONObject dp = object.getJSONObject("data")
                        .getJSONObject("params")
                        .getJSONObject("args")
                        .getJSONObject("dp");
                dp.put("pa0", Integer.valueOf(message));
                MqttMessage newMessage = new MqttMessage(object.toString().getBytes());
                newMessage.setQos(0);
                client.publish(topic, newMessage);
            } catch (MqttException e) {
            }
        } else {
            try {
                JSONObject payload = JSONObject.parseObject("{\n" +
                        "\"C10104073912\": [{\n" +
                        "    \"dp\": {\n" +
                        "        \"pa0\": 1,\n" +
                        "        \"duty0\": 40,\n" +
                        "        \"inV\": 223,\n" +
                        "        \"inI1\": 100,\n" +
                        "        \"inP1\": 0,\n" +
                        "        \"inE1\": 20,\n" +
                        "        \"pf1\": 0,\n" +
                        "        \"inT\": 32,\n" +
                        "        \"utime1\": 19462\n" +
                        "    }\n" +
                        "}]\n" +
                        "}");

                // 获取动态键名（设备MAC地址）
                String deviceKey = payload.keySet().iterator().next();
                // 获取dp对象
                JSONArray deviceArray = payload.getJSONArray(deviceKey);
                JSONObject dpObject = deviceArray.getJSONObject(0).getJSONObject("dp");
                // 提取目标值
                int sw = dpObject.getInteger("pa0");
                int ld = dpObject.getInteger("duty0");
                int inV = dpObject.getInteger("inV");
                int inI1 = dpObject.getInteger("inI1");
                JSONArray objects = new JSONArray();
                JSONObject ldMessage = new JSONObject();
                JSONObject swMessage = new JSONObject();
                JSONObject inVMessage = new JSONObject();
                JSONObject iniMessage = new JSONObject();
                ldMessage.put("id", "ld");
                ldMessage.put("value", ld);
                swMessage.put("id", "sw");
                swMessage.put("value", sw);
                inVMessage.put("id", "voltage");
                inVMessage.put("value", inV);
                iniMessage.put("id", "electricCurrent");
                iniMessage.put("value", inI1);
                objects.add(ldMessage);
                objects.add(swMessage);
                objects.add(inVMessage);
                objects.add(iniMessage);
                MqttClient iot = MqttListener.clientMap.get("iot");
                if (!iot.isConnected()) {
                    iot.connect();
                    iot.subscribe("/38/#");
                }
                MqttMessage replyMessage = new MqttMessage(objects.toJSONString().getBytes());
                replyMessage.setQos(1);
                String replyTopic = String.format("/38/%s/property/post", deviceKey);
                iot.publish(replyTopic, replyMessage);
            } catch (MqttException e) {

            }
        }
    }
}
