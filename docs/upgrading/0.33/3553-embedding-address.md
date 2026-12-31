---
section: operators
breaking: no
situation: An embedding endpoint that moves to another address (`retrieval.embedding.baseUrl`, or the `baseUrl` of a credential file) with the same model name
before: the stored vectors are used again, also when the new address serves another model under that name
after: every text is embedded once at the new address. Going back embeds nothing
action: none. If a gateway chooses the model by a header, change `retrieval.embedding.model` when you change the header, because a header is not part of what finds a stored vector
---
