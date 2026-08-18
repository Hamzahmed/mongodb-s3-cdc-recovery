try {
  rs.status();
  print("replica set already initialized");
} catch (error) {
  rs.initiate({
    _id: "rs0",
    members: [{ _id: 0, host: "mongo:27017" }]
  });
  print("replica set initialized");
}
