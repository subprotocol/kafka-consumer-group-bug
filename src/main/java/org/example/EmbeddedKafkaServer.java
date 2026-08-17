package org.example;

import kafka.server.KafkaConfig;
import kafka.server.KafkaRaftServer;
import kafka.tools.StorageTool;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.utils.Time;

import java.io.IOException;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

public class EmbeddedKafkaServer {

    private boolean started = false;
    private int brokerPort = -1;
    private int controllerPort = -1;
    private Path logDir = null;
    private KafkaRaftServer server = null;

    public String bootstrapServer() {
        return "localhost:" + brokerPort;
    }

    public void startup() {
        try {
            brokerPort = unusedPort();
            controllerPort = unusedPort();
            logDir = Files.createTempDirectory("embedded-kafka");
            Properties properties = new Properties();
            properties.put("process.roles", "broker,controller");
            properties.put("node.id", "1");
            properties.put("controller.quorum.voters", "1@localhost:" + controllerPort);
            properties.put("listeners", "PLAINTEXT://localhost:" + brokerPort
                    + ",CONTROLLER://localhost:" + controllerPort);
            properties.put("advertised.listeners", "PLAINTEXT://localhost:" + brokerPort);
            properties.put("listener.security.protocol.map", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT");
            properties.put("controller.listener.names", "CONTROLLER");
            properties.put("inter.broker.listener.name", "PLAINTEXT");
            properties.put("log.dirs", logDir.toAbsolutePath().toString());
            properties.put("metadata.log.dir", logDir.toAbsolutePath().toString());
            properties.put("num.partitions", "1");
            properties.put("offsets.topic.replication.factor", "1");
            properties.put("transaction.state.log.replication.factor", "1");
            properties.put("transaction.state.log.min.isr", "1");

            properties.put("share.coordinator.state.topic.replication.factor", "1");
            formatKraftStorage(properties);
            server = new KafkaRaftServer(new KafkaConfig(properties), Time.SYSTEM);

            server.startup();
            started = true;
        } catch (IOException e) {
            throw new RuntimeException("Unable to start kafka", e);
        }
    }

    public void shutdown() {
        if (!started)
            return;

        server.shutdown();
        server.awaitShutdown();
    }

    public void createTopic(String topicName) {
        final Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServer());
        final int numPartitions = 1;
        final short replicationFactor = 1;

        try (AdminClient adminClient = AdminClient.create(properties)) {
            final NewTopic newTopic = new NewTopic(topicName, numPartitions, replicationFactor);
            final CreateTopicsResult result = adminClient.createTopics(List.of(newTopic));
            final KafkaFuture<Void> future = result.values().get(topicName);
            try {
                future.get();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    private static void formatKraftStorage(Properties brokerProperties) throws IOException {
        Path configFile = Files.createTempFile("server", ".properties");
        try {
            try (OutputStream output = Files.newOutputStream(configFile)) {
                brokerProperties.store(output, "Server Properties");
            }
            int exitCode = StorageTool.execute(new String[]{
                    "format",
                    "--config", configFile.toString(),
                    "--cluster-id", org.apache.kafka.common.Uuid.randomUuid().toString()
            }, System.out);
            if (exitCode != 0) {
                throw new IllegalStateException("Storage formatting failed with exit code " + exitCode);
            }
        } finally {
            Files.deleteIfExists(configFile);
        }
    }

    private static int unusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}

