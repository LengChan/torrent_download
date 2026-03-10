# app/service/P2P/DHT/sorted_node_set.rb
# 简单的排序集合实现，用于替代 Ruby 3.0+ 中移除的 SortedSet
require 'set'

module P2P
  module DHT
    class SortedNodeSet
      def initialize(&comparator)
        @items = []
        @item_set = Set.new  # 用于快速查找，避免重复
        @comparator = comparator || proc { |a, b| a <=> b }
      end

      def add(item)
        return self if @item_set.include?(item)
        
        @item_set.add(item)
        
        # 使用二分查找插入，保持排序
        insert_index = @items.bsearch_index { |x| @comparator.call(x, item) > 0 } || @items.size
        @items.insert(insert_index, item)
        
        self
      end

      def delete(item)
        return unless @item_set.include?(item)
        
        @item_set.delete(item)
        @items.delete(item)
        self
      end

      def include?(item)
        @item_set.include?(item)
      end

      def take(n)
        @items.take(n)
      end

      def first(n = nil)
        n ? @items.take(n) : @items.first
      end

      def last(n = nil)
        n ? @items.last(n) : @items.last
      end

      def size
        @items.size
      end

      def empty?
        @items.empty?
      end

      def each(&block)
        @items.each(&block)
      end

      def reject!(&block)
        rejected = @items.select(&block)
        rejected.each do |item|
          @item_set.delete(item)
          @items.delete(item)
        end
        rejected.any? ? self : nil
      end

      def clear
        @items.clear
        @item_set.clear
        self
      end

      def to_a
        @items.dup
      end
    end
  end
end

