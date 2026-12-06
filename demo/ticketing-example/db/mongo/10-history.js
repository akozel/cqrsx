// The read side of release 1 of the box office: the documents of its views and the checkpoints of their
// projections, at the end of the journal. Dumped from release 1 as they are (canonical Extended JSON, see the
// .json files next to this script). Runs once, on a clean database, by the entrypoint of the MongoDB image.
const fs = require('fs');
const database = db.getSiblingDB('ticketing_read');
for (const collection of ['concert_halls', 'fan_wallets', 'projection_checkpoints']) {
  const documents = EJSON.parse(fs.readFileSync(`/docker-entrypoint-initdb.d/${collection}.json`, 'utf8'));
  database.getCollection(collection).insertMany(documents);
}
