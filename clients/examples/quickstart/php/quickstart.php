<?php

declare(strict_types=1);

/**
 * Kosha quickstart: write ordinary documents, then search them.
 *
 *   composer require decover/kosha
 *   export KOSHA_HOST=... KOSHA_API_KEY=...
 *   php quickstart.php
 */

require __DIR__ . '/vendor/autoload.php';

use Decover\Kosha\F;
use Decover\Kosha\Kosha;

$kosha = Kosha::fromEnv(); // reads KOSHA_HOST and KOSHA_API_KEY
$docs = $kosha->namespace(
    'quickstart-' . bin2hex(random_bytes(4)),
    types: ['status' => 'keyword'],
);

$docs->create();
$docs->upsert([
    ['id' => '1', 'title' => 'breach of contract', 'status' => 'open', 'year' => 2024],
    ['id' => '2', 'title' => 'merger antitrust review', 'status' => 'closed', 'year' => 2023],
]);

$result = $docs->search('breach', [
    'filter' => F::eq('status', 'open'),
    'limit' => 5,
]);

foreach ($result['hits'] as $hit) {
    printf("%s %.3f %s\n", $hit['id'], $hit['score'], $hit['document']['title']);
}

$hitIds = array_map(static fn (array $h): string => $h['id'], $result['hits']);
if ($hitIds !== ['1']) {
    throw new RuntimeException('unexpected search hits: ' . json_encode($result));
}

$doc2 = $docs->get('2');
if ($doc2 === null || ($doc2['year'] ?? null) !== 2023) {
    throw new RuntimeException('unexpected get(2) result: ' . json_encode($doc2));
}

echo 'count: ' . $docs->count()['count'] . "\n";
$docs->drop();
