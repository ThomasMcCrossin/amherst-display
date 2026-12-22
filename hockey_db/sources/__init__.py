"""One module per source. Each has two functions, and nothing else calls into it:

``collect(archive, origins) -> dict``  copies what the source has into the archive; returns counts, never names.
``load(db, archive) -> None``          writes the archive's files to the database. No other input: no clock, no
                                       network, no path outside the archive. The same files give the same rows.
"""
