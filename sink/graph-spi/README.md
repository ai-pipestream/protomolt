# Graph provider capability contracts and SPI

`:protomolt-graph-spi` (`sink/graph-spi`) defines the provider-neutral RDF 1.1 and 1.2 term
hierarchy, SPARQL dataset restriction contracts, dual-dialect (`validate.v1` and `buf.validate`)
`GraphProviderCapabilities` and `GraphPublicationReceipt` protobuf contracts, `GraphProvider` SPI,
`ServiceProfile` + `DescriptorArtifact` RPC discovery (`GraphServiceProfileDiscovery`), and the
shared `GraphProviderConformanceContract` (`testFixtures`, for the tests of this build only).

This module carries zero Apache Jena runtime dependencies (`checkRuntimeBoundaries`).
