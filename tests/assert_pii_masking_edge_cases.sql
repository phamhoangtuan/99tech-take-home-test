-- Edge-case assertions for PII masking and keyed hashing macros.
-- Returns (check_name, record_key) for each violation.

WITH cases AS (
    SELECT
        case_name,
        first_name,
        email,
        phone,
        expected_name,
        expected_email,
        expected_phone
    FROM (
        VALUES
            (
                'normal', 'Michael', 'michael.1@mail.example',
                '+61443348445', 'M***', 'm***@mail.example', '+61****445'
            ),
            ('nulls', NULL, NULL, NULL, NULL, NULL, NULL),
            ('empty', '', '   ', '', NULL, NULL, NULL),
            (
                'malformed_email', 'A', 'not-an-email', '12345',
                'A***', 'n***', '***'
            ),
            ('unicode', '李', 'x@y.z', '123456', '李***', 'x***@y.z', '123****456')
    ) AS t (
        case_name, first_name, email, phone,
        expected_name, expected_email, expected_phone
    )
),

mask_failures AS (
    SELECT
        case_name AS record_key,
        'mask_' || case_name AS check_name
    FROM cases
    WHERE
        {{ mask_name('first_name') }} IS DISTINCT FROM expected_name
        OR {{ mask_email('email') }} IS DISTINCT FROM expected_email
        OR {{ mask_phone('phone') }} IS DISTINCT FROM expected_phone
),

hash_checks AS (
    SELECT 'hash_deterministic' AS check_name
    WHERE
        {{ hash_pii("'User@Example.com'") }}
        <> {{ hash_pii("' user@example.com '") }}
    UNION ALL
    SELECT 'hash_distinct'
    WHERE {{ hash_pii("'a@x.com'") }} = {{ hash_pii("'b@x.com'") }}
    UNION ALL
    SELECT 'hash_format'
    WHERE
        NOT REGEXP_MATCHES(
            {{ hash_pii("'User@Example.com'") }}, '^[0-9a-f]{64}$'
        )
    UNION ALL
    SELECT 'hash_null'
    WHERE {{ hash_pii('NULL') }} IS NOT NULL
)

SELECT
    check_name,
    record_key
FROM mask_failures
UNION ALL
SELECT
    check_name,
    'edge_case' AS record_key
FROM hash_checks
