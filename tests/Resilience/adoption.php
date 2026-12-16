<?php

// Only the disposable adoption application opts into both tested gateway capabilities.
return [
    'adoption' => [
        'backends' => ['primary' => 'conditional-metadata', 'fallback' => 'create-only'],
    ],
];
