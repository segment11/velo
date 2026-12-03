package io.velo.metric


import spock.lang.Specification

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class SimpleGaugeTest extends Specification {
    def 'concurrent collect and raw getter mutation does not throw'() {
        given:
        def g = new SimpleGauge('concurrent_test', 'test', 'label')
        g.register()

        def errors = Collections.synchronizedList(new ArrayList<Throwable>())
        def latch = new CountDownLatch(2)
        def iterations = 500

        when:
        Thread.start {
            try {
                iterations.times {
                    g.clearRawGetterList()
                    g.addRawGetter {
                        Map<String, SimpleGauge.ValueWithLabelValues> map = new HashMap<>()
                        map.put('x' + it, new SimpleGauge.ValueWithLabelValues(1.0, ['v']))
                        map
                    }
                }
            } catch (Throwable t) {
                errors << t
            } finally {
                latch.countDown()
            }
        }

        Thread.start {
            try {
                iterations.times {
                    g.collect()
                }
            } catch (Throwable t) {
                errors << t
            } finally {
                latch.countDown()
            }
        }

        latch.await(10, TimeUnit.SECONDS)

        then:
        errors.isEmpty()
    }

    def 'test add getter and collect'() {
        given:
        def g = new SimpleGauge('test', 'test', 'slot')

        def labelValues = ['0']
        def labelValues2 = ['1']

        when:
        g.register()
        g.set('123', 123.0, '0')
        g.addRawGetter {
            Map<String, SimpleGauge.ValueWithLabelValues> map = [:]
            map.put('a', new SimpleGauge.ValueWithLabelValues(1.0, labelValues))
            map.put('b', new SimpleGauge.ValueWithLabelValues(2.0, labelValues2))
            map
        }

        g.addRawGetter {
            Map<String, SimpleGauge.ValueWithLabelValues> map = [:]
            map.put('c', new SimpleGauge.ValueWithLabelValues(3.0, labelValues2))
            map
        }

        def mfsList = g.collect()

        then:
        g.rawGetterList.size() == 2
        mfsList.size() == 1
        mfsList[0].name == 'test'
        mfsList[0].samples.size() == 4

        when:
        g.clearRawGetterList()
        then:
        g.rawGetterList.size() == 0
    }

    def 'samples include label names from constructor'() {
        given:
        def g = new SimpleGauge('global', 'Global metrics.', 'slot')
        g.register()
        g.addRawGetter {
            Map<String, SimpleGauge.ValueWithLabelValues> map = new HashMap<>()
            map.put('global_up_time', new SimpleGauge.ValueWithLabelValues(100.0, ['-1']))
            map
        }

        when:
        def mfsList = g.collect()
        def sample = mfsList[0].samples.find { it.name == 'global_up_time' }

        then:
        sample != null
        sample.labelNames == ['slot']
        sample.labelValues == ['-1']
    }

    def 'samples without label names lose label values'() {
        given:
        def g = new SimpleGauge('no_labels', 'No labels gauge.')
        g.register()
        g.addRawGetter {
            Map<String, SimpleGauge.ValueWithLabelValues> map = new HashMap<>()
            map.put('metric_x', new SimpleGauge.ValueWithLabelValues(42.0, ['-1']))
            map
        }

        when:
        def mfsList = g.collect()
        def sample = mfsList[0].samples.find { it.name == 'metric_x' }

        then:
        sample != null
        sample.labelNames == []
        sample.labelValues == ['-1']
    }

    def 'collect isolates throwing raw getter and preserves distinct label series in set'() {
        given:
        def g = new SimpleGauge('isolated_metrics', 'Isolated metrics.', 'slot')
        g.set('slot_keys', 10.0, '0')
        g.set('slot_keys', 20.0, '1')
        g.set('slot_keys', 25.0, '1')
        g.addRawGetter {
            throw new IllegalStateException('boom during scrape')
        }
        g.addRawGetter {
            Map<String, SimpleGauge.ValueWithLabelValues> map = new HashMap<>()
            map.put('healthy_metric', new SimpleGauge.ValueWithLabelValues(7.0, ['0']))
            map
        }

        when:
        def mfsList = g.collect()
        def samples = mfsList[0].samples

        then:
        samples.size() == 3
        samples.find { it.name == 'slot_keys' && it.labelValues == ['0'] }?.value == 10.0d
        samples.find { it.name == 'slot_keys' && it.labelValues == ['1'] }?.value == 25.0d
        samples.find { it.name == 'healthy_metric' && it.labelValues == ['0'] }?.value == 7.0d
    }
}
