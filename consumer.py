#!/usr/bin/env python3
"""
Consumer RabbitMQ pour le TP 29
Reçoit des messages depuis la queue 2iteQueue
"""

import pika
import sys
import time

def main():
    # Configuration de la connexion RabbitMQ
    RABBITMQ_HOST = 'localhost'
    RABBITMQ_PORT = 5672
    RABBITMQ_USER = 'guest'
    RABBITMQ_PASS = 'guest'
    EXCHANGE_NAME = '2iteExchange'
    EXCHANGE_TYPE = 'direct'
    QUEUE_NAME = '2iteQueue'
    ROUTING_KEY = ''  # Routing key vide comme configuré dans le TP
    
    try:
        # Établissement de la connexion
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                port=RABBITMQ_PORT,
                credentials=credentials
            )
        )
        
        channel = connection.channel()
        
        # Déclaration de l'exchange (s'il n'existe pas déjà)
        channel.exchange_declare(
            exchange=EXCHANGE_NAME,
            exchange_type=EXCHANGE_TYPE,
            durable=True
        )
        
        # Déclaration de la queue (durable)
        channel.queue_declare(
            queue=QUEUE_NAME,
            durable=True
        )
        
        # Binding entre l'exchange et la queue
        channel.queue_bind(
            exchange=EXCHANGE_NAME,
            queue=QUEUE_NAME,
            routing_key=ROUTING_KEY
        )
        
        print(f"✅ Connecté à RabbitMQ sur {RABBITMQ_HOST}:{RABBITMQ_PORT}")
        print(f"✅ Exchange '{EXCHANGE_NAME}' de type '{EXCHANGE_TYPE}'")
        print(f"✅ Queue '{QUEUE_NAME}' durable créée/liée")
        print(f"✅ Binding effectué avec routing key: '{ROUTING_KEY}'")
        print("=" * 50)
        print("👂 En attente de messages... (CTRL+C pour arrêter)")
        print("=" * 50)
        
        # Callback pour traiter les messages reçus
        def callback(ch, method, properties, body):
            message = body.decode('utf-8')
            timestamp = time.strftime('%H:%M:%S')
            print(f"📥 [{timestamp}] Message reçu: '{message}'")
            
            # Accusé de réception (ACK)
            ch.basic_ack(delivery_tag=method.delivery_tag)
            print("✅ Message traité et acquitté")
            print("-" * 30)
        
        # Configuration du consumer
        channel.basic_qos(prefetch_count=1)  # Un message à la fois
        channel.basic_consume(
            queue=QUEUE_NAME,
            on_message_callback=callback
        )
        
        # Démarrage du consumer (bloquant)
        channel.start_consuming()
        
    except pika.exceptions.AMQPConnectionError as e:
        print(f"❌ Erreur de connexion à RabbitMQ: {e}")
        print("💡 Vérifiez que le conteneur RabbitMQ est bien démarré")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n🛑 Arrêt du consumer demandé")
        try:
            connection.close()
            print("🔌 Connexion fermée")
        except:
            pass
        sys.exit(0)
    except Exception as e:
        print(f"❌ Erreur inattendue: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
