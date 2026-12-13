#!/bin/bash
# Runs once on first start: least-privilege app user, readWrite on "sentiment" only
mongosh admin -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --quiet --eval "
db.getSiblingDB('sentiment').createUser({
  user: '$MONGO_APP_USER', pwd: '$MONGO_APP_PASSWORD',
  roles: [{role: 'readWrite', db: 'sentiment'}]
})"
