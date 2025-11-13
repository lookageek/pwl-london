package com.kafka.demo;

import com.kafka.demo.producers.BetaProducer;
import com.kafka.demo.producers.GammaProducer;
import com.kafka.demo.producers.EpsilonProducer;
import com.kafka.demo.consumers.OmicronConsumer;
import com.kafka.demo.consumers.LambdaConsumerGroup;
import com.kafka.demo.consumers.KappaConsumer;

public class Main {
    public static void main(String[] args) {
        if (args.length == 0) {
            printUsage();
            System.exit(1);
        }

        String component = args[0];

        switch (component.toLowerCase()) {
            case "beta":
                BetaProducer.run();
                break;
            case "gamma":
                GammaProducer.run();
                break;
            case "epsilon":
                EpsilonProducer.run();
                break;
            case "omicron":
                OmicronConsumer.run();
                break;
            case "lambda":
                LambdaConsumerGroup.run();
                break;
            case "kappa":
                KappaConsumer.run();
                break;
            default:
                System.err.println("Unknown component: " + component);
                printUsage();
                System.exit(1);
        }
    }

    private static void printUsage() {
        System.out.println("Usage: java -jar kafka-demo.jar <component>");
        System.out.println();
        System.out.println("Producers:");
        System.out.println("  Beta     - Wind sensor producer (250ms interval)");
        System.out.println("  Gamma    - Wind sensor producer (500ms interval)");
        System.out.println("  Epsilon  - Temperature sensor producer (250ms interval)");
        System.out.println();
        System.out.println("Consumers:");
        System.out.println("  Omicron  - Wind sensor consumer (run 2 instances separately)");
        System.out.println("  Lambda   - Temperature sensor consumer group (3 consumers)");
        System.out.println("  Kappa    - Wind sensor archiver to JSON file");
    }
}
