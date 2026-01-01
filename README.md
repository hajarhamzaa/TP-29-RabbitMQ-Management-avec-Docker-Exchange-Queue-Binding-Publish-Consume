# TP 29 : RabbitMQ (Management) avec Docker + Exchange/Queue/Binding + Publish/Consume

Ce projet complète le TP 29 en fournissant le code Python pour interagir avec RabbitMQ.
<img width="472" height="232" alt="image" src="https://github.com/user-attachments/assets/81c7f22f-257f-4ba3-ad4c-02b9e1e46ce3" />
<img width="1330" height="505" alt="image" src="https://github.com/user-attachments/assets/48f40631-0437-4369-aef9-bb0b4cbec5d7" />
<img width="707" height="272" alt="image" src="https://github.com/user-attachments/assets/4924f710-853c-45f4-b5a3-88f4fff31b88" />


## Prérequis

- Docker Desktop installé et en cours d'exécution
- Python 3.7+ installé
- Conteneur RabbitMQ démarré (voir étapes ci-dessous)

## Installation des dépendances

```bash
pip install -r requirements.txt
```

## Démarrage de RabbitMQ

1. **Télécharger l'image** :
```bash
docker pull rabbitmq:3.12.9-management
```

2. **Lancer le conteneur** :
```bash
docker run -d --hostname rabbit --name rabbit-server -p 15672:15672 -p 5672:5672 rabbitmq:3.12.9-management
```

3. **Vérifier le conteneur** :
```bash
docker ps
```

4. **Accéder à l'interface web** :
   - URL : http://localhost:15672
   - Identifiants : guest / guest

## Configuration via l'interface web

1. **Créer l'exchange** :
   - Aller dans l'onglet "Exchanges"
   - Nom : `2iteExchange`
   - Type : `direct`
   - Durability : `Durable`

2. **Créer la queue** :
   - Aller dans "Queues and Streams"
   - Nom : `2iteQueue`
   - Type : `Classic`
   - Durability : `Durable`

3. **Faire le binding** :
   - Retourner dans "Exchanges" → `2iteExchange`
   - Section "Bindings"
   - To queue : `2iteQueue`
   - Routing key : (vide)

## Scripts Python

### 1. Publisher (`publisher.py`)
Envoie des messages à l'exchange `2iteExchange`.

```bash
python publisher.py
```

### 2. Consumer (`consumer.py`)
Reçoit les messages depuis la queue `2iteQueue`.

```bash
python consumer.py
```

### 3. Démonstration complète (`demo_complete.py`)
Script complet qui crée l'infrastructure et teste l'envoi/réception.

```bash
python demo_complete.py
```

## Utilisation recommandée

1. **Démarrer RabbitMQ** (Docker)
2. **Configurer l'infrastructure** (via interface web ou demo_complete.py)
3. **Tester avec la démonstration complète** :
   ```bash
   python demo_complete.py
   ```
4. **Tests séparés** :
   - Terminal 1 : `python consumer.py` (laisser tourner)
   - Terminal 2 : `python publisher.py` (envoyer des messages)

## Architecture

```
Publisher → Exchange (2iteExchange) → Queue (2iteQueue) → Consumer
           Type: direct              Type: Classic
           Durable: true             Durable: true
           Routing key: ""           Binding: ""
```

## Messages de test

Les scripts utilisent les messages suivants :
- "Hi I'm HAJAR from RabbitMQ WebUI"
- "Message test 2 - TP RabbitMQ 29"
- "Python Publisher en fonctionnement!"
- "Dernier message de test"

## Vérification

Vous pouvez vérifier l'état des messages via l'interface web :
- Aller dans "Queues and Streams"
- Cliquer sur `2iteQueue`
- Voir les statistiques et les messages en attente

## Arrêt du conteneur

```bash
docker stop rabbit-server
docker rm rabbit-server
```

## Dépannage

- **Connexion refusée** : Vérifiez que le conteneur RabbitMQ est bien démarré
- **Messages non reçus** : Vérifiez le binding entre l'exchange et la queue
- **Permission refusée** : L'utilisateur `guest` ne fonctionne que depuis localhost
