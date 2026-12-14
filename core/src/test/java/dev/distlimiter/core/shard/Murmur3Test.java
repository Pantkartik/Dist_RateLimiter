package dev.distlimiter.core.shard;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Expected values come from the reference MurmurHash3 x64 128 (python mmh3, seed 0, first 64 bits, signed). */
class Murmur3Test {

    private static final Object[][] VECTORS = {
            {"", 0L},
            {"a", -8839064797231613815L},
            {"aa", -5241784023046708369L},
            {"aaa", -4737872923231490581L},
            {"aaaa", 1237352945988462559L},
            {"aaaaa", -4757904742703863763L},
            {"aaaaaa", -6933802564131127315L},
            {"aaaaaaa", -4089667460711168923L},
            {"aaaaaaaa", 178482463900775481L},
            {"aaaaaaaaa", -595916093140730012L},
            {"aaaaaaaaaa", -5636645186252937252L},
            {"aaaaaaaaaaa", 2716579923436677995L},
            {"aaaaaaaaaaaa", 735817160087379466L},
            {"aaaaaaaaaaaaa", -4277409561503929167L},
            {"aaaaaaaaaaaaaa", 2198122251747634590L},
            {"aaaaaaaaaaaaaaa", 9009355242376953788L},
            {"aaaaaaaaaaaaaaaa", -954455200256842034L},
            {"aaaaaaaaaaaaaaaaa", 8030503933958084248L},
            {"aaaaaaaaaaaaaaaaaa", 4694502123325078727L},
            {"aaaaaaaaaaaaaaaaaaa", 3070212658285713140L},
            {"aaaaaaaaaaaaaaaaaaaa", 4849331752478006068L},
            {"aaaaaaaaaaaaaaaaaaaaa", -5947129152006466962L},
            {"aaaaaaaaaaaaaaaaaaaaaa", -2267379046856247633L},
            {"aaaaaaaaaaaaaaaaaaaaaaa", -8500983242624488906L},
            {"aaaaaaaaaaaaaaaaaaaaaaaa", -8006901286817875607L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaa", -5447863833187150247L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaa", -4014984063180324118L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaa", 5025101993388527023L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaa", 78198228803581095L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaa", -7298637901329922547L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 4274413434446988769L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 7817872334988170225L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", -1875293877327795475L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", -2292680244614409027L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 1930662331411354124L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 1582419863961949953L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", -5702507658542314850L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", -5583628818938295855L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", -4368390850012945797L},
            {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 7340940358297458050L},
            {"hello", -3758069500696749310L},
            {"The quick brown fox jumps over the lazy dog", -2068352364225029268L},
            {"user:12345", -8339725354620553174L},
            {"node-0#17", 1601400875279370439L},
            {"héllo wörld ✓", -2059770620019671436L}
    };

    @Test
    void matchesTheReferenceImplementationForEveryTailLength() {
        for (Object[] v : VECTORS) {
            assertEquals((long) (Long) v[1], Murmur3.hash64((String) v[0]), "input: '" + v[0] + "'");
        }
    }
}
