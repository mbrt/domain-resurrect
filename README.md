# domain-resurrect

This is the code for blog post: [Resurrecting valuable expired domains](https://blog.mbrt.dev/posts/domain-resurrect/).

## Test locally

To test locally, download some WAT files from CommonCrawl into the `data`
directory. For example, look into a
[snapshot](https://commoncrawl.org/blog/august-2025-crawl-archive-now-available)
and download the `wat.paths.gz`.

Then, get some paths from there:

```sh
gunzip wat.paths.gz | head
```

and download them into the `data` directory:

```sh
cd data
wget https://data.commoncrawl.org/${WAT_PATH}
```

After the data is available, you can more quickly test by running
`hack/run-local.sh`.
