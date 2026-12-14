Headers, payloads and resources
=================================

Task consists of two elements: **headers** and **payload**. 

Task headers
------------

Headers specify the purpose of a task and determine how task will be routed by karton-system. They're defined by flat collection of keys and values.

Example:

.. code-block:: python

    task = Task(
        headers = {
            "type": "sample",
            "kind": "runnable",
            "platform": "win32",
            "extension": "dll"
        }
    )

Consumers listen for specific set of headers, which is defined by `filters`.


.. code-block:: python

    class GenericUnpacker(Karton):
        """
        Performs sample unpacking
        """
        identity = "karton.generic-unpacker"
        filters = [
            {
                "type": "sample",
                "kind": "runnable"
            },
            {
                "type": "sample",
                "kind": "script",
                "platform": "win32"
            }
        ]

        def process(self, task: Task) -> None:
            # Get incoming task headers
            headers = task.headers
            self.log.info("Got %s sample from %s", headers["kind"], headers["origin"])

If Karton-System finds that a task matches any of subsets defined by consumer queue filters then the task will be routed to that queue.

Following the convention proposed in examples above, it means that ``GenericUnpacker`` will get all tasks contain samples directly runnable in sandboxes (regardless of target platform) or Windows 32-bit only scripts.

Headers can be used to process our input differently, depending on the kind of sample:

.. code-block:: python

    class GenericUnpacker(Karton):
        ...

        def process(self, task: Task) -> None:
            # Get incoming task headers
            headers = task.headers
            if headers["kind"] == "runnable":
                self.process_runnable()
            elif headers["kind"] == "script":
                self.process_script()

Few headers have special meaning and are added automatically by Karton to incoming/outgoing tasks.

- :code:`{"origin": "<identity>"}` specifies the identity of task sender. It can be used for listening for tasks incoming only from predefined identity.
- :code:`{"receiver": "<identity>"}` is added by Karton when task is routed to the consumer queue. On the receiver side, value is always equal to :code:`self.identity`

Filter patterns
---------------

.. versionadded:: 5.0.0

Filter matching follows two simple rules. If we want task to be routed to the consumer:

- task headers must match **any** of consumer filters
- task headers match consumer filter if they match **all values** defined in filter

Starting from 5.0.0, consumer filters support basic wildcards and exclusions.

========================  ==============================================================================
       Pattern                                           Meaning
------------------------  ------------------------------------------------------------------------------
``{"foo": "bar"}``        matches 'bar' value of 'foo' header
``{"foo": "ba?"}``        matches 'ba' value followed by any character
``{"foo": "ba*"}``        matches 'ba' value followed by any substring (including empty)
``{"foo": "ba[rz]"}``     matches 'ba' value followed by 'r' or 'z' character
``{"foo": "ba[!rz]"}``    matches 'ba' value followed by any character other than 'r' or 'z'
========================  ==============================================================================

Filter logic can be used to fulfill specific use-cases:

====================================  ==============================================================================
   ``filters`` value                                     Meaning
------------------------------------  ------------------------------------------------------------------------------
``[]``                                matches no tasks (no headers allowed). Can be used to turn off queue and consume tasks left.
``[{}]``                              matches any task (no header conditions). Can be used to intercept all tasks incoming to Karton.
``[{"foo": "bar"}, {"foo": "baz"}]``  'foo' header is required and must have 'bar' or 'baz' value.
====================================  ==============================================================================

.. versionadded:: 5.5.0

Sometimes a more flexible behavior is necessary. This should be done with caution, as Karton can handle quite complex
workflows without resorting to this. The need to use complex task filtering rules may mean that one is doing something not in the "spirit" of Karton.

The advanced filter syntax is based on MongoDB syntax. See `MongoDB documentation <https://www.mongodb.com/docs/manual/reference/operator/query/>`_
for a detailed explanation.

In case of Karton, the following operators are allowed:

- Comparison: :code:`$eq`, :code:`ne` :code:`$gt`, :code:`$gte`, :code:`$lt`, :code:`$lte` 
- Logical: :code:`$and`, :code:`$or`, :code:`$not`, :code:`$nor`
- Array: :code:`$in`, :code:`$nin`, :code:`$all`, :code:`$elemMatch`, :code:`$size`
- Miscellaneous: :code:`$type`, :code:`$mod`, :code:`$regex`, :code:`$elemMatch`

For some concrete examples, consider these filters:

.. code-block:: python

    filters = [
        {  # checks if `version` header is a number greater than 3
            "type": "sample",
            "version": {"$gt": 3},
        },
        {  # checks if `tags` header contain both "emotet" and "dump"
            "type": "sample",
            "tags": {"$all": ["emotet", "dump"]},
        },
        {  # checks if `platform` header is either "win32" or "linux"
            "type": "sample",
            "platform": {"$in": ["win32", "linux"]},
        },
        {  # checks if `respect` header contains a prime number of letters "f"
            "type": "sample",
            "respect": {"$not": {"$regex": r"^f?$|^(ff+?)\1+$"}}
        },
    ]

.. warning::

    Filter styles don't mix well, and wildcard patterns only work at the top level.
    For example, the following won't work as expected:

    .. code-block:: python

        filters = [
            { "version": {"$or": ["win*", "linux*"]} },
        ]

    Instead you have to use regex explicitly: 

    .. code-block:: python

        filters = [{
            "version": {
                "$or": [
                    {"$regex": "win.*"},
                    {"$regex": "linux.*"},
                ],
            }
        ]

    Or just:

    .. code-block:: python

        filters = [
            { "version": {"$regex": "win.*|linux.*"} },
        ]


.. _list-valued-headers:

Deprecated: Matching list-valued headers
----------------------------------------

Header values are usually plain strings, but nothing prevents a producer
from setting a list value, e.g. :code:`{"tags": ["document", "runnable"]}`.

For compatibility with services written for older Karton versions, consumer
filters are matched against **single elements** of a list header value, instead
of matching the value as a whole. The following filter accepts the task above,
because the :code:`"document"` filter value matches one of the elements:

.. code-block:: python

    filters = [
        {"type": "sample", "tags": "document"},
    ]

For dict conditions, each key of the condition may be satisfied by a different
element of the list, and nested lists are flattened first:

.. code-block:: python

    filters = [
        {"type": "sample", "aux": {"kind": "installer", "arch": "x86"}},
    ]
    # matches, even though no single element contains both keys
    headers = {"type": "sample", "aux": [{"kind": "installer"}, {"arch": "x86"}]}

.. deprecated:: 6.1.2

    Matching filter conditions against single elements of list header values
    is deprecated and will be removed in Karton 7.0.0. From that version,
    filter values must match the whole header value. If your services rely
    on this behavior, express the same intent explicitly, e.g. with the
    :code:`$in` operator, which accepts both plain and list values:

    .. code-block:: python

        filters = [
            # matches "document" and any list containing it
            {"tags": {"$in": ["document"]}},
        ]


.. _egress-filters:

Egress filters
---------------

.. versionadded:: 6.1.0

The ``egress_filters`` attribute of a :class:`karton.core.Producer` declares which **outgoing**
task headers are allowed.

.. code-block:: python

    class MyKarton(Karton):
        identity = "karton.my-karton"
        filters = [
            {"type": "sample", "kind": "raw"},
        ]
        egress_filters = [
            {"type": "sample", "stage": "recognized"},
            {"type": "sample", "stage": "unrecognized"}
        ]

``egress_filters`` use the same syntax as the consumer ``filters``.

The default value for ``egress_filters`` is ``[{}]``, the catch-all filter.

When service authentication is enabled, egress filters are enforced by the
:ref:`Karton Gateway <gateway-setup>`, based on service access token. Producers also checks the
egress filters before sending a task.

The ``karton-auth claims`` command will generate proper claims automatically from a class definition:

.. code-block:: console

    $ karton-auth claims my_karton:MyKarton

but you can also pass the filters explicitly:

.. code-block:: console

    $ karton-auth claims --identity karton.my-karton \
        --egress-filters '[{"type": "sample", "kind": "processed"}]'

``karton-auth`` automatically appends proper conditions for the ``origin`` header.
For debug-enabled kartons, also `{identity}.*-dev` is allowed.


Task payload
------------

Payload is also a dictionary, but it's not required to be a flat structure like headers are. Its contents do not affect the routing so task semantics must be defined by headers.

.. code-block:: python

    task = Task(
        headers = ...,
        payload = {
            "entrypoints": [
                "_ExampleFunction@12"
            ],
            "matched_rules": {
                ...
            },
            "sample": Resource("original_name.dll", path="uploads/original_name.dll")
        }
    )

Payload can be accessed by Consumer using :py:meth:`Task.get_payload` method.

.. code-block:: python

    class KartonService(Karton):
        ...
        def process(self, task: Task) -> None:
            entrypoints = task.get_payload("entrypoints", default=[])

But payload dictionary itself still must be **lightweight and JSON-encodable**, because it's stored in Redis along with the whole task definition. 

If task operates on binary blob or complex structure, which is probably the most common use-case, payload can still be used to store the reference to that object. The only requirement is that object must be placed in separate, shared storage, available for both Producer and Consumer. That's exactly how :class:`Resource` objects work.

Resource objects
----------------

Resources are part of a payload that represent a reference to the file or other binary large object. All objects of that kind are stored in S3-compatible storage, which is used as shared object storage between Karton subsystems.

.. code-block:: python

    task = Task(
        headers = ...,
        payload = {
            "sample": Resource("original_name.dll", path="uploads/original_name.dll")
        }
    )

Resource objects created by producer (:class:`LocalResource`) are uploaded to S3 and transformed to :class:`RemoteResource` objects.
RemoteResource is lazy object that allows to download the object contents via :py:attr:`RemoteResource.content` property.


.. code-block:: python

    class GenericUnpacker(Karton):
        ...

        def unpack(self, packed_content: bytes) -> bytes:
            ...

        def process(self, task: Task) -> None:
            # Get sample resource
            sample = task.get_resource("sample")
            # Do the job
            unpacked = self.unpack(sample.content)
            # Publish the results
            task = Task(
                headers={
                    "type": "sample",
                    "kind": "unpacked"
                },
                payload={
                    "sample": Resource("unpacked", content=unpacked)
                }
            )
            self.send_task(task)

If expected resource is too big for in-memory processing or we want to launch external tools that need the file system path, resource contents can be downloaded using :py:meth:`RemoteResource.download_to_file` or :py:meth:`RemoteResource.download_temporary_file`.

.. code-block:: python

    class KartonService(Karton):
        ...
        def process(self, task: Task) -> None:
            archive = task.get_resource("archive")
            with archive.download_temporary_file() as f:
                # f is file-like named object
                archive_path = f.name

If you want to pass original sample along with new task, you can just put a reference back into its payload.

.. code-block:: python

    task = Task(
        headers={
            "type": "sample",
            "kind": "unpacked"
        },
        payload={
            "sample": Resource("unpacked", content=unpacked),
            "parent": sample  # Reference to original (packed) sample
        }
    )
    self.send_task(task)

Each resource has its own metadata store where we can provide additional information about file e.g. SHA-256 checksum

.. code-block:: python
    
    sample = Resource("sample.exe", 
                      content=sample_content,
                      metadata={
                        "sha256": hashlib.sha256(sample_content).hexdigest()
                      })


Starting from v5.0.0, resources can be nested in other objects like lists or dictionaries.

.. code-block:: python

    task = Task(
        headers={
            "type": "analysis",
            "kind": "artifacts"
        },
        payload={
            "artifacts": [
                Resource("file1", content=file1),
                Resource("file2", content=file2),
                Resource("file3", content=file3)
            ]
            "parent": sample  # Reference to original (packed) sample
        }
    )
    self.send_task(task)


More information about resources can be found in API documentation.

Directory resource objects
--------------------------

Resource objects work well for single files, but sometimes we need to deal with bunch of artifacts e.g. process memory dumps from dynamic analysis. Very common way to do that is to pack them into Zip archive using Python `zipfile module <https://docs.python.org/3/library/zipfile.html>`_ facilities.

Karton library includes a helper method for that kind of archives, called :func:`LocalResource.from_directory`.

.. code-block:: python

    task = Task(
        headers={
            "type": "analysis"
        },
        payload={
            "dumps": LocalResource.from_directory(analysis_id, 
                                                  directory_path=f"analyses/{analysis_id}/dumps"),
        }
    )
    self.send_task(task)

Files contained in ``directory_path`` are stored under relative paths to the provided directory path. Default compression level is ``zipfile.ZIP_DEFLATED`` instead of ``zipfile.ZIP_STORED``.

Directory resources are deserialized to the usual :class:`RemoteResource` objects but as they carry a ZIP file they can be extracted directly to the directory using :func:`RemoteResource.extract_temporary`

.. code-block:: python

    class KartonService(Karton):
        ...
        def process(self, task: Task) -> None:
            dumps = task.get_resource("dumps")
            with dumps.extract_temporary() as dumps_path:
                ...

If you don't want to extract all files, you can work directly with :class:`zipfile.ZipFile` object, which after entering a ``zip_file()`` context manager will be internally downloaded from S3 to the temporary file using :py:meth:`RemoteResource.download_temporary_file` method.

.. code-block:: python

    class KartonService(Karton):
        ...
        def process(self, task: Task) -> None:
            dumps = task.get_resource("dumps")

            with dumps.zip_file() as zipf:
                with zipf.open("sample_info.txt") as info:
                    ...

More information about resources can be found in API documentation.

Persistent payload
------------------

Persistent payloads are propagated to the whole task subtree. The common use-case is to keep information related not with single artifact but the whole analysis, so they're available everywhere even if not explicitly passed by the Karton Service.

.. code-block:: python

    task = Task(
        headers=...,
        payload=...,
        payload_persistent={
            "uploader": "psrok1"
        }
    )

Incoming persistent payload (task received by Karton Service) is merged by Karton library with the outgoing tasks (result tasks sent by Karton Service). Karton service can't overwrite or delete the incoming payload keys. 

.. code-block:: python

    class KartonService(Karton):
        ...
        def process(self, task: Task) -> None:
            uploader = task.get_payload("uploader")

            assert task.is_payload_persistent("uploader")

            task = Task(
                headers=...,
                payload=...
            )
            # Outgoing task also contains "uploader" key
            self.send_task(task)

Regular payloads and persistent payload keys have common namespace so persistent payload can't be overwritten by regular payload as well e.g.

.. code-block:: python

    task = Task(
        headers=...,
        payload={
            "common_key": "<this will be ignored>"
        },
        payload_persistent={
            "common_key": "<and this value will be used>"
        }
    )

.. warning::

    Because merging strategy is quite aggressive, it's not recommended to overuse that feature. They should be treated as "analysis-wide payload". It's recommended to set them only in initial task.
    
    Don't store any references to resources or other heavy objects here, unless you need to. Persistent payload is, as the name says, persistent, so it is propagated to the whole task subtree and **can't be removed** during analysis. Resource referenced by persistent payload won't be garbage-collected until the whole analysis (task subtree) ends, even if it's not needed by further analysis steps.

Persistent headers
------------------

.. versionadded:: 5.2.0

Headers that are propagated to the whole task subtree, so consumers don't need to remember about passing these values to child tasks.

Using persistent headers you can mark properties that are crucial for routing and should be kept for analysis artifacts as well:

* Analysis volatility if we don't want to report and persist artifacts from analysis, so tasks are not routed to reporter services
* Analysis confidentiality if we shouldn't pass artifacts to 3rd party services and they should be considered internal
* Marking analysis as test cases, so we can pass only testing analyses to testing consumers

Semantics are similar to persistent payload:

.. code-block:: python

    task = Task(
        headers=...,
        payload=...,
        headers_persistent={
            "uploader": "psrok1"
        }
    )


``headers_persistent`` passed to Task are merged with ``self.headers`` with keys marked internally as persistent.

Headers precedence is as follows:

* ``headers_persistent`` from parent task (most important)
* ``headers_persistent`` from current task
* ``headers`` from current task (least important)

Following these rules: persistent headers propagate to the whole subtree and always override other headers with the same key.
