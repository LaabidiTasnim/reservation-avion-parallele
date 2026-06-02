# Simulation parallèle d'un système de réservation de sièges d'avion

## Contexte

Ce projet est réalisé dans le cadre du module Traitements Intensifs, Parallèles et Benchmarking.

L'objectif est de simuler un système de réservation de sièges d'avion dans lequel plusieurs agences et plusieurs clients travaillent en parallèle.

## Principe

- Chaque agence est représentée par un processus.
- Chaque client est représenté par un thread.
- Les sièges sont stockés dans une mémoire partagée.
- Un sémaphore protège la réservation afin d'éviter qu'un même siège soit réservé deux fois.
- Une file de messages est utilisée pour transmettre les logs.
- Un pipe est utilisé pour synchroniser le démarrage des agences.
- Un benchmark séquentiel est utilisé comme référence de comparaison.

## Compilation

```bash
gcc -O2 -Wall -Wextra -pthread reservation_avion.c -o reservation_avion
