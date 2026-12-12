# Étape 2 — Environnement Windows

Installer Git, Python et Docker Desktop. Activer le moteur WSL 2 et les conteneurs Linux dans Docker Desktop, puis attendre le démarrage du moteur. Ouvrir PowerShell à la racine du dépôt. Python local sert à la validation et à la conversion des TXT. Les traitements distribués utilisent les dépendances de l’image Spark du projet.

```powershell
Get-Location
git branch --show-current
Get-Item compose.yaml, docker/spark/Dockerfile, scripts/04_exploration/validate_fd001.py
wsl --status
```

Si la partie serveur de `docker version` est indisponible, vérifier Docker Desktop et le contexte actif avec `docker context show` avant de construire les images. La première construction nécessite un accès aux images et aux dépendances externes. Le test suivant télécharge aussi `hello-world` si nécessaire.

```powershell
git --version
python --version
docker version
docker compose version
docker run --rm hello-world
docker info --format 'CPU logiques: {{.NCPU}} | RAM en octets: {{.MemTotal}}'
```

Les versions observées étaient Git 2.49.0, Docker 28.5.1 et Docker Compose 2.40.2. Le message `Hello from Docker!` a confirmé le démarrage d’un conteneur Linux depuis PowerShell. Le moteur voyait quatre cœurs logiques et environ 13,7 Gio de RAM. Le dépôt contient le fichier Compose et les Dockerfiles utilisés à [l’étape 3](03_infrastructure.md).
