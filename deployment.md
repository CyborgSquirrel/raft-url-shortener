# Local deployment

To deploy locally, run the following command:

```bash
./tool docker-compose up
```

It will build all the necessary executables, build all the necessary docker
containers, and start up a docker compose with them.

Then you can run the helper script with:

```bash
./tool docker-helper
```

From the helper script, you're able to perform two types of requests:

- SET: Takes a long URL, then generates and returns a shortened version
- GET: Takes a short URL, then looks up and returns the long version

# Azure deployment

To deploy on Azure, edit the `RG_NAME`, `RG_LOCATION`,
`CONTAINER_REGISTRY_NAME`, `STORAGE_ACCOUNT_NAME`, `STORAGE_CONTAINER_NAME`
variables in `deployment.env` to your liking. Then run the following commands:

```bash
./tool az-create-resource-group
./tool az-create-container-registry
./tool az-create-storage-account
./tool az-deploy
```

Then you can run the helper script with:

```bash
./tool az-helper
```

This helper works the same as the one described in the local deployment section.
