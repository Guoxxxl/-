package com.hmdp.service.impl;

import cn.hutool.core.lang.TypeReference;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import com.hmdp.service.IShopTypeService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

import static com.hmdp.utils.RedisConstants.CACHE_SHOP_TYPE_KEY;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {

    @Autowired
    private StringRedisTemplate stringRedisTemplate;
    @Override
    public Result queryTypeList() {
        //从redis中查询商铺类型缓存
        String shopType = stringRedisTemplate.opsForValue().get(CACHE_SHOP_TYPE_KEY);
        //判断缓存是否命中
        if (StrUtil.isNotBlank(shopType)) {
            //命中返回数据
            List<ShopType> shopTypeList = JSONUtil.toBean(shopType, new TypeReference<List<ShopType>>() {}, true);
            return Result.ok(shopTypeList);
        }
        //未命中，查询数据库
        List<ShopType> shopTypeList = list();
        //判断商铺类型数据是否为空
        if (shopTypeList == null || shopTypeList.isEmpty()) {
            //为空，返回错误
            return Result.fail("商铺类型数据不存在");
        }
        //不为空，写入redis
        stringRedisTemplate.opsForValue().set(CACHE_SHOP_TYPE_KEY, JSONUtil.toJsonStr(shopTypeList));
        //返回数据
        return Result.ok(shopTypeList);
    }
}
