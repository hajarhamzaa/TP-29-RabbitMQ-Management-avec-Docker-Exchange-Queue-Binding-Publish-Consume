#!/usr/bin/env python3
"""
Publisher RabbitMQ pour le TP 29
Envoie des messages à l'exchange 2iteExchange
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
        
        print(f"✅ Connecté à RabbitMQ sur {RABBITMQ_HOST}:{RABBITMQ_PORT}")
        print(f"✅ Exchange '{EXCHANGE_NAME}' de type '{EXCHANGE_TYPE}' prêt")
        print("=" * 50)
        
        # Messages de test
        messages = [
            "Hi I'm HAJAR from RabbitMQ WebUI",
            "Message test 2 - TP RabbitMQ 29",
            "Python Publisher en fonctionnement!",
            "Dernier message de test"
        ]
        
        # Envoi des messages
        for i, message in enumerate(messages, 1):
            # Publication du message (routing key vide pour exchange direct)
            channel.basic_publish(
                exchange=EXCHANGE_NAME,
                routing_key='',  # Routing key vide comme configuré dans le TP
                body=message.encode('utf-8'),
                properties=pika.BasicProperties(
                    delivery_mode=2,  # Rend le message persistant
                    content_type='text/plain'
                )
            )
            
            print(f"📤 Message {i} envoyé: '{message}'")
            time.sleep(1)  # Pause d'1 seconde entre les messages
        
        print("=" * 50)
        print(f"✅ {len(messages)} messages publiés avec succès!")
        
        # Fermeture de la connexion
        connection.close()
        print("🔌 Connexion fermée")
        
    except pika.exceptions.AMQPConnectionError as e:
        print(f"❌ Erreur de connexion à RabbitMQ: {e}")
        print("💡 Vérifiez que le conteneur RabbitMQ est bien démarré")
        sys.exit(1)
    except Exception as e:
        print(f"❌ Erreur inattendue: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
