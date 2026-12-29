"""EHCVM section 16B corrections reviewed for GH #2214.

Each entry gives a check on the selected source records, then the operation,
served input and crop, target unit code and label, and the one-based record
numbers in the released file. A unit code of zero leaves the unit alone.
The check covers both the instructions and the original answers.
"""

REVIEWED = {
    ('Benin', '2018-19'): (
        "7b86f8e8ef8ab4c1befdea75ae3f948926206f6227cdda935976bc084e3cb8c6",
        {
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                281, 465, 1048, 4118, 4977, 7756, 7938,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                283, 2847, 7935,
            ),
            ('purchase-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                5460, 5546,
            ),
            ('purchase-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                1365,
            ),
            ('use-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                281, 714, 3798, 7756, 7938,
            ),
            ('use-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                283, 713, 2847, 3799, 7935,
            ),
            ('use-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                50, 1040, 1727, 3410, 5136, 5212,
            ),
            ('use-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                7668,
            ),
            ('use-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                2989,
            ),
            ('use-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                4744,
            ),
        },
    ),
    ('Benin', '2021-22'): (
        "f34ec1f3fbab194f706516bccad9af9a2ee3b1c93ec2002599b7a2ddba5896b5",
        {
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                16175, 44643, 46271, 57711, 79315,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                2687, 13181, 22487, 36017, 57709, 60371,
            ),
            ('purchase-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                1944, 2450, 4540, 11448, 15056, 16596, 32854, 35868, 42776,
            ),
            ('purchase-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                7, 3175,
            ),
            ('purchase-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                3041,
            ),
            ('use-from-plot-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                44643,
            ),
            ('use-from-plot-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                57709,
            ),
            ('use-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                35007, 57711, 79315,
            ),
            ('use-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                35005,
            ),
            ('use-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                3902, 8192, 9512, 11162, 69286,
            ),
            ('use-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                70077,
            ),
            ('use-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                7243, 28473,
            ),
            ('use-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                28471,
            ),
        },
    ),
    ('Burkina_Faso', '2018-19'): (
        "2ba6536734a56583f70b205947749bd27b8ccd483e554e28a8899585f2dfe072",
        {
            ('purchase-in-50kg-sacks', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                11355,
            ),
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                891, 2053, 3502, 3535, 3561, 4500, 4744, 5970, 6126, 6683, 8506, 9813, 10061, 10457,
                10951, 11841, 12813, 15241, 16566, 16976, 17467, 17520, 20514, 22129, 22215,
            ),
            ('purchase-in-50kg-sacks', 'Phosphate', '(not crop-specific)', 2, 'Kilogramme'): (
                22765,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                278, 2052, 3503, 4498, 4903, 5967, 6682, 8508, 15243, 16567, 16980, 17521,
            ),
            ('purchase-tonne-read-as-litre', 'Fungicide', '(not crop-specific)', 4, 'Litre'): (
                17738,
            ),
            ('purchase-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                1259, 2096, 2734, 4098, 4990, 5149, 13637, 18090, 19774, 20494, 20822, 21294, 22362,
                22434,
            ),
            ('purchase-tonne-read-as-litre', 'Other phytosanitary', '(not crop-specific)', 4, 'Litre'): (
                20528,
            ),
            ('purchase-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                635, 6583, 17537,
            ),
            ('purchase-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                4031, 4957, 10731, 16176, 19128,
            ),
            ('purchase-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                7290, 13656,
            ),
            ('use-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                891, 2053, 3502, 4500, 5970, 6126, 6683, 8506, 9813, 10061, 10457, 10951, 11841,
                12813, 15241, 16566, 16976, 17467, 17520, 22129, 22215,
            ),
            ('use-in-50kg-sacks', 'Phosphate', '(not crop-specific)', 2, 'Kilogramme'): (
                22765,
            ),
            ('use-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                278, 2052, 3503, 4498, 4903, 5967, 6682, 8508, 15243, 16567, 16980, 17521,
            ),
            ('use-tonne-read-as-litre', 'Fungicide', '(not crop-specific)', 4, 'Litre'): (
                9732,
            ),
            ('use-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                2414, 14594, 16552, 21002,
            ),
            ('use-unit-read-as-kilogram', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                12007,
            ),
            ('use-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                2152, 18464,
            ),
            ('use-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                16382,
            ),
        },
    ),
    ('Burkina_Faso', '2021-22'): (
        "f02620928e0f446f8c90e790bbb17bab18d4c2dae44269fa523c940141e21cd1",
        {
            ('use-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                32884,
            ),
        },
    ),
    ('CotedIvoire', '2018-19'): (
        "bf1e0458c350be10b6bd40eca68d6bdcede56a992f2432c5edcc2b8d76461c30",
        {
            ('purchase-in-50kg-sacks', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                3979, 4156,
            ),
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                475, 486, 1101, 1335, 2384, 2771, 3825, 3974, 4378, 4657, 5243, 5371, 6607, 6720,
                6795, 6996, 10235, 10614, 10764, 11044, 11102,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                1337, 2772, 5962, 6794, 8540, 10236, 11098,
            ),
            ('purchase-tonne-read-as-litre', 'Fungicide', '(not crop-specific)', 4, 'Litre'): (
                3124, 3876, 5112, 9148,
            ),
            ('purchase-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                169, 582, 756, 1126, 1609, 2013, 2291, 2580, 2852, 4263, 4772, 5582, 5937, 6319,
                6503, 6555, 7224, 7248, 7656, 7933, 8608, 9313, 9668, 10038, 11202,
            ),
            ('purchase-tonne-read-as-litre', 'Other phytosanitary', '(not crop-specific)', 4, 'Litre'): (
                3228,
            ),
            ('purchase-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                1418, 4525, 5192, 6797, 9077, 9147, 10332, 10785,
            ),
            ('purchase-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                4633, 8758,
            ),
            ('use-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                475, 486, 2152, 3825, 3974, 4657, 6996, 10235,
            ),
            ('use-tonne-read-as-litre', 'Fungicide', '(not crop-specific)', 4, 'Litre'): (
                2253,
            ),
            ('use-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                32, 644, 1363, 1689, 2197, 2988, 3395, 3495, 4852, 5486, 6400, 8369, 9285, 10064,
                10222, 10878, 11159,
            ),
            ('use-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                1428, 1810, 1862, 5489, 6391, 8611, 8675, 9546,
            ),
            ('use-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                7509,
            ),
            ('use-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                6174, 8969,
            ),
        },
    ),
    ('CotedIvoire', '2021-22'): (
        "d54629cebc5c5ed64a2f3608f374faf29e6ef88a3fca444ea55bce8de5f1844c",
        {
            ('payment-hundredfold', 'Organic manure', '(not crop-specific)', 0, ''): (
                147288,
            ),
            ('purchase-in-50kg-sacks', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                46262,
            ),
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                14200, 45211, 50989, 51591, 81781, 81877, 129452, 132966, 139934, 167147, 181871,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                2234, 3367, 12934, 16240, 50987, 81779, 129450, 166384, 167145, 186042,
            ),
            ('purchase-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                8713, 23346, 52416, 69789, 107242, 114332, 147662, 157775,
            ),
            ('purchase-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                8881, 32671, 33765, 121812, 149764, 151611,
            ),
            ('purchase-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                176863,
            ),
            ('use-in-50kg-sacks', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                46262,
            ),
            ('use-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                11690, 14200, 45211, 50989, 51591, 81781, 81877, 129452, 132966, 139934, 167147,
                181871,
            ),
            ('use-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                2234, 3367, 11688, 12934, 14303, 50987, 81779, 166384, 167145, 186042,
            ),
            ('use-tonne-read-as-litre', 'Fungicide', '(not crop-specific)', 4, 'Litre'): (
                149766,
            ),
            ('use-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                9716, 76182, 106997, 119996, 149765, 152362,
            ),
            ('use-tonne-read-as-litre', 'Other phytosanitary', '(not crop-specific)', 4, 'Litre'): (
                80683,
            ),
        },
    ),
    ('Guinea-Bissau', '2018-19'): (
        "1bdf681302d2f8f8c2a8a63a3f388b407b7af1b5b467a2c2dc7b5c6c9f666c57",
        {
            ('use-tonne-read-as-litre', 'Produtos fitossanitários - Pesticidas', '(not crop-specific)', 4, 'Litro'): (
                889,
            ),
            ('use-unit-read-as-kilogram', 'Phosphate', '(not crop-specific)', 2, 'Quilograma'): (
                1746,
            ),
        },
    ),
    ('Mali', '2018-19'): (
        "4ae331ff3ec85fdb760a0ab813d74d882c5cb55dac3f8032925b254f5eb4846b",
        {
            ('purchase-in-50kg-sacks', 'DAP et autres engrais inorganiques', '(not crop-specific)', 2, 'Kilogramme'): (
                883, 3012, 4323, 4338, 4596, 4608, 4713, 4773, 6437, 6513, 6579, 7351, 7365, 8877,
            ),
            ('purchase-in-50kg-sacks', 'Engrais inorganiques - Phosphates', '(not crop-specific)', 2, 'Kilogramme'): (
                880, 1109, 1142, 3019, 3975, 4745, 4772, 4830, 4945, 7924, 7933, 8872,
            ),
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                1002, 1130, 1135, 1139, 1994, 9156,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                881, 899, 990, 1000, 1006, 1132, 1134, 1140, 1369, 1375, 1884, 3969, 4322, 4337,
                4607, 4652, 4712, 4728, 4746, 4771, 4786, 4804, 4831, 4949, 5646, 6436, 6514, 6530,
                6594, 7922, 7937, 7953, 7969, 8869, 9155, 9186,
            ),
            ('purchase-prices-no-other-household', 'DAP et autres engrais inorganiques', '(not crop-specific)', 0, ''): (
                8551,
            ),
            ('use-from-plot-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                899, 4712, 4728, 4949,
            ),
            ('use-in-50kg-sacks', 'DAP et autres engrais inorganiques', '(not crop-specific)', 2, 'Kilogramme'): (
                883, 4323, 4338, 4596, 4608, 4713, 4773, 6437, 6513, 6579, 7351, 7365, 8877,
            ),
            ('use-in-50kg-sacks', 'Engrais inorganiques - Phosphates', '(not crop-specific)', 2, 'Kilogramme'): (
                880, 1109, 4745, 4772, 4830, 4945, 7924, 7933, 8872,
            ),
            ('use-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                1002, 1130, 1135, 9156,
            ),
            ('use-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                881, 990, 1000, 1006, 1132, 1134, 1369, 1375, 4322, 4337, 4607, 4746, 4771, 4786,
                4804, 4831, 5646, 6436, 6514, 6530, 6594, 7922, 7937, 7953, 7969, 8869, 9155, 9186,
            ),
            ('use-tonne-read-as-litre', 'Fungicide', '(not crop-specific)', 4, 'Litre'): (
                2962,
            ),
            ('use-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                260, 6880, 7352,
            ),
            ('use-tonne-read-as-litre', 'Other phytosanitary', '(not crop-specific)', 4, 'Litre'): (
                3066,
            ),
            ('use-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                2880, 8430,
            ),
            ('use-unit-read-as-kilogram', 'DAP et autres engrais inorganiques', '(not crop-specific)', 2, 'Kilogramme'): (
                8551,
            ),
            ('use-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                3389,
            ),
            ('use-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                3353,
            ),
        },
    ),
    ('Mali', '2021-22'): (
        "b8a76c4b95fab89ae6bdd0275ba424061066225359558c6301c3e011f7a3f299",
        {
            ('purchase-in-50kg-sacks', 'DAP et autres engrais inorganiques', '(not crop-specific)', 2, 'Kilogramme'): (
                53334,
            ),
            ('purchase-in-50kg-sacks', 'Engrais inorganiques - Phosphates', '(not crop-specific)', 2, 'Kilogramme'): (
                8188, 39978,
            ),
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                5659, 15163, 16769, 23721, 35183, 53685,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                5657, 7637, 27415, 30253, 36017, 40505,
            ),
            ('purchase-prices-no-other-household', 'Urea', '(not crop-specific)', 0, ''): (
                31001,
            ),
            ('purchase-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                5970, 14792, 27222, 30280, 40708, 40796,
            ),
            ('purchase-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                19697, 28893,
            ),
            ('purchase-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                8033, 25611,
            ),
            ('use-from-plot-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                27415,
            ),
            ('use-in-50kg-sacks', 'DAP et autres engrais inorganiques', '(not crop-specific)', 2, 'Kilogramme'): (
                53334,
            ),
            ('use-in-50kg-sacks', 'Engrais inorganiques - Phosphates', '(not crop-specific)', 2, 'Kilogramme'): (
                8188, 39978,
            ),
            ('use-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                5659, 15163, 16769, 23721, 35183, 53685,
            ),
            ('use-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                5657, 7637, 36017, 40505,
            ),
            ('use-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                22113, 31001,
            ),
        },
    ),
    ('Senegal', '2018-19'): (
        "cea828e758a7596fa45a6a51d2d57dca7627958da0263833f019b58fbea16e74",
        {
            ('purchase-in-50kg-sacks', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                240, 383, 4130, 5319, 9238, 9572,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                3115, 6555, 8679,
            ),
            ('purchase-unit-read-as-kilogram', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                2244,
            ),
            ('purchase-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                3389,
            ),
            ('use-in-50kg-sacks', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                9238,
            ),
            ('use-unit-read-as-kilogram', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                2244,
            ),
        },
    ),
    ('Senegal', '2021-22'): (
        "9eb902dd23ed523eb2dd44bd5fcef969512f21c377d1208b71b42915eeedd663",
        {
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                50659, 60319, 68837, 72888,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                36949, 43224,
            ),
            ('purchase-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                51895,
            ),
            ('use-from-plot-sacks', 'NPK', '(not crop-specific)', 1, 'Kg'): (
                60319, 72888,
            ),
        },
    ),
    ('Togo', '2018'): (
        "4b5f9b6d5770f29dee975de5568c0189232558873eeb5891d99f83554abb65b0",
        {
            ('purchase-in-50kg-sacks', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                5690,
            ),
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                1501, 2897, 4797, 6833, 7288, 7808, 8204, 11533, 12559,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                2658, 2965, 3437, 3470, 6835, 8202, 8579, 9992, 10329, 11265, 12905, 13161,
            ),
            ('purchase-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                1101, 2028, 2939, 6816, 12274,
            ),
            ('purchase-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                5916,
            ),
            ('purchase-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                843,
            ),
            ('purchase-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                1335, 10339, 11380,
            ),
            ('use-in-50kg-sacks', 'DAP', '(not crop-specific)', 2, 'Kilogramme'): (
                5690,
            ),
            ('use-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                6833, 8204,
            ),
            ('use-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                6835, 8202, 8579, 9992,
            ),
            ('use-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                3537, 7612, 7804,
            ),
            ('use-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                1566, 2480,
            ),
            ('use-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                13129,
            ),
        },
    ),
    ('Togo', '2021-22'): (
        "946002c0f64b2aba7628397bd7ad176e9e8ca0b60db4aeeb4aaf82a854eb6116",
        {
            ('purchase-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                1532, 7113, 11979,
            ),
            ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                1387, 1531, 2120, 5097, 7460, 15253, 15269,
            ),
            ('purchase-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                3170, 3758, 4345, 5609, 12338,
            ),
            ('purchase-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                11093,
            ),
            ('purchase-unit-read-as-kilogram', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                3389, 12846,
            ),
            ('purchase-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                3826, 8707, 12522,
            ),
            ('use-from-plot-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                5097,
            ),
            ('use-in-50kg-sacks', 'NPK', '(not crop-specific)', 2, 'Kilogramme'): (
                1532, 7113,
            ),
            ('use-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                1387, 1531, 2120, 7460, 15253, 15269,
            ),
            ('use-tonne-read-as-litre', 'Herbicide', '(not crop-specific)', 4, 'Litre'): (
                1428, 2322, 4749, 9816,
            ),
            ('use-tonne-read-as-litre', 'Pesticide', '(not crop-specific)', 4, 'Litre'): (
                2302,
            ),
            ('use-unit-read-as-kilogram', 'Urea', '(not crop-specific)', 2, 'Kilogramme'): (
                8927,
            ),
        },
    ),
}
