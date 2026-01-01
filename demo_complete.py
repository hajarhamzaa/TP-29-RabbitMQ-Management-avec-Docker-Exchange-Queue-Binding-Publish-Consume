#!/usr/bin/env python3
"""
Script de démonstration complète pour le TP 29 RabbitMQ
Crée l'exchange, la queue, le binding et envoie/reçoit des messages
"""

import pika
import sys
import time
import threading

class RabbitMQManager:
    def __init__(self):
        self.RABBITMQ_HOST = 'localhost'
        self.RABBITMQ_PORT = 5672
        self.RABBITMQ_USER = 'guest'
        self.RABBITMQ_PASS = 'guest'
        self.EXCHANGE_NAME = '2iteExchange'
        self.EXCHANGE_TYPE = 'direct'
        self.QUEUE_NAME = '2iteQueue'
        self.ROUTING_KEY = ''
        self.connection = None
        self.channel = None
        
    def connect(self):
        """Établir la connexion à RabbitMQ"""
        try:
            credentials = pika.PlainCredentials(self.RABBITMQ_USER, self.RABBITMQ_PASS)
            self.connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=self.RABBITMQ_HOST,
                    port=self.RABBITMQ_PORT,
                    credentials=credentials
                )
            )
            self.channel = self.connection.channel()
            print(f"✅ Connecté à RabbitMQ sur {self.RABBITMQ_HOST}:{self.RABBITMQ_PORT}")
            return True
        except Exception as e:
            print(f"❌ Erreur de connexion: {e}")
            return False
    
    def setup_infrastructure(self):
        """Créer l'exchange, la queue et le binding"""
        try:
            # Création de l'exchange
            self.channel.exchange_declare(
                exchange=self.EXCHANGE_NAME,
                exchange_type=self.EXCHANGE_TYPE,
                durable=True
            )
            print(f"✅ Exchange '{self.EXCHANGE_NAME}' créé")
            
            # Création de la queue
            self.channel.queue_declare(
                queue=self.QUEUE_NAME,
                durable=True
            )
            print(f"✅ Queue '{self.QUEUE_NAME}' créée")
            
            # Binding
            self.channel.queue_bind(
                exchange=self.EXCHANGE_NAME,
                queue=self.QUEUE_NAME,
                routing_key=self.ROUTING_KEY
            )
            print(f"✅ Binding effectué entre '{self.EXCHANGE_NAME}' et '{self.QUEUE_NAME}'")
            
            return True
        except Exception as e:
            print(f"❌ Erreur lors du setup: {e}")
            return False
    
    def publish_messages(self, messages):
        """Publier des messages"""
        try:
            for i, message in enumerate(messages, 1):
                self.channel.basic_publish(
                    exchange=self.EXCHANGE_NAME,
                    routing_key=self.ROUTING_KEY,
                    body=message.encode('utf-8'),
                    properties=pika.BasicProperties(
                        delivery_mode=2,  # Message persistant
                        content_type='text/plain'
                    )
                )
                print(f"📤 Message {i} publié: '{message}'")
                time.sleep(0.5)
            
            print(f"✅ {len(messages)} messages publiés avec succès!")
            return True
        except Exception as e:
            print(f"❌ Erreur lors de la publication: {e}")
            return False
    
    def consume_messages(self, max_messages=5):
        """Consommer des messages"""
        messages_received = []
        
        def callback(ch, method, properties, body):
            message = body.decode('utf-8')
            timestamp = time.strftime('%H:%M:%S')
            print(f"📥 [{timestamp}] Message reçu: '{message}'")
            messages_received.append(message)
            ch.basic_ack(delivery_tag=method.delivery_tag)
            
            if len(messages_received) >= max_messages:
                print(f"✅ {len(messages_received)} messages reçus, arrêt du consumer")
                ch.stop_consuming()
        
        try:
            self.channel.basic_qos(prefetch_count=1)
            self.channel.basic_consume(
                queue=self.QUEUE_NAME,
                on_message_callback=callback
            )
            
            print("👂 Démarrage du consumer...")
            self.channel.start_consuming()
            return messages_received
        except Exception as e:
            print(f"❌ Erreur lors de la consommation: {e}")
            return []
    
    def get_queue_info(self):
        """Obtenir des informations sur la queue"""
        try:
            method = self.channel.queue_declare(
                queue=self.QUEUE_NAME,
                durable=True,
                passive=True  # Ne crée pas, juste vérifie
            )
            print(f"📊 Queue '{self.QUEUE_NAME}' - Messages en attente: {method.method.message_count}")
            return method.method.message_count
        except Exception as e:
            print(f"❌ Erreur lors de la récupération des infos: {e}")
            return 0
    
    def close(self):
        """Fermer la connexion"""
        if self.connection and not self.connection.is_closed:
            self.connection.close()
            print("🔌 Connexion fermée")

def main():
    print("🚀 Démonstration complète TP 29 - RabbitMQ")
    print("=" * 60)
    
    manager = RabbitMQManager()
    
    # Connexion
    if not manager.connect():
        sys.exit(1)
    
    # Setup de l'infrastructure
    if not manager.setup_infrastructure():
        manager.close()
        sys.exit(1)
    
    print("\n" + "=" * 60)
    print("📤 PHASE 1: Publication des messages")
    print("=" * 60)
    
    # Messages de test
    test_messages = [
        "Hi I'm HAJAR from RabbitMQ WebUI",
        "Message test 2 - TP RabbitMQ 29",
        "Python Publisher en fonctionnement!",
        "Dernier message de test",
        "Message bonus pour le test"
    ]
    
    # Publication
    manager.publish_messages(test_messages)
    
    # Vérification de la queue
    print("\n📊 Vérification de la queue:")
    manager.get_queue_info()
    
    print("\n" + "=" * 60)
    print("📥 PHASE 2: Consommation des messages")
    print("=" * 60)
    
    # Consommation
    received_messages = manager.consume_messages(len(test_messages))
    
    print("\n" + "=" * 60)
    print("📋 RÉSUMÉ")
    print("=" * 60)
    print(f"✅ Messages publiés: {len(test_messages)}")
    print(f"✅ Messages reçus: {len(received_messages)}")
    
    if len(test_messages) == len(received_messages):
        print("🎉 Tous les messages ont été correctement transmis!")
    else:
        print("⚠️ Il y a une différence entre les messages envoyés et reçus")
    
    # Vérification finale de la queue
    print("\n📊 État final de la queue:")
    remaining_messages = manager.get_queue_info()
    
    manager.close()
    print("\n🏁 Démonstration terminée!")

if __name__ == "__main__":
    main()
